use std::pin::Pin;
use std::task::{Context, Poll};

use crowdb_access_s3::auth::StreamingPayloadVerifier;
use hyper::body::{Body, Bytes, Frame};
use hyper::HeaderMap;

mod checksum;
mod chunks;
mod content_md5;

const MAX_RECEIVE_FRAME_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Debug, thiserror::Error)]
pub enum UploadEncodingError {
    #[error("invalid upload framing")]
    Framing,
    #[error("upload length exceeds its declared bounds")]
    Length,
    #[error("upload exceeds the request byte limit")]
    TooLarge,
    #[error("upload chunk signature is invalid")]
    Signature,
    #[error("upload checksum is invalid")]
    Checksum,
    #[error("upload transport failed")]
    Transport,
}

pub struct UploadBody<Input> {
    input: Input,
    buffered: Bytes,
    chunks: Option<chunks::Chunks>,
    checksum: Option<checksum::Checksum>,
    content_md5: content_md5::ContentMd5,
    length: Option<u64>,
    trailer_seen: bool,
    wire_length: Option<u64>,
    wire_bytes: u64,
    max_wire_bytes: u64,
    has_integrity: bool,
    done: bool,
    failure: Option<UploadEncodingError>,
    metrics: Option<fn(usize)>,
}

impl<Input> UploadBody<Input> {
    /// The streaming verifier must come from authenticating these exact headers.
    /// Returned data is staging input; only successful EOF authorizes publication.
    /// # Errors
    /// Rejects ambiguous framing, unsupported checksums and excessive encoded lengths.
    pub fn new(
        input: Input,
        headers: &HeaderMap,
        verifier: Option<StreamingPayloadVerifier>,
        max_wire_bytes: u64,
    ) -> Result<Self, UploadEncodingError> {
        let wire_length = length_header(headers, "content-length")?;
        if wire_length.is_some_and(|length| length > max_wire_bytes) {
            return Err(UploadEncodingError::TooLarge);
        }
        let (length, chunks, checksum, streaming_integrity) = if let Some(verifier) = verifier {
            if header(headers, "content-encoding")? != Some("aws-chunked") {
                return Err(UploadEncodingError::Framing);
            }
            let length = length_header(headers, "x-amz-decoded-content-length")?
                .ok_or(UploadEncodingError::Framing)?;
            if length > max_wire_bytes {
                return Err(UploadEncodingError::TooLarge);
            }
            if !verifier.has_trailer() && headers.contains_key("x-amz-trailer") {
                return Err(UploadEncodingError::Framing);
            }
            let checksum = checksum::Checksum::from_headers(headers, verifier.has_trailer())?;
            let streaming_integrity = verifier.is_signed() || checksum.is_some();
            (
                Some(length),
                Some(chunks::Chunks::new(verifier, checksum, length)),
                None,
                streaming_integrity,
            )
        } else {
            if headers.contains_key("x-amz-decoded-content-length")
                || headers.contains_key("x-amz-trailer")
                || header(headers, "content-encoding")?
                    .is_some_and(|value| value.split(',').any(|encoding| encoding.trim() == "aws-chunked"))
            {
                return Err(UploadEncodingError::Framing);
            }
            (
                wire_length,
                None,
                checksum::Checksum::from_headers(headers, false)?,
                false,
            )
        };
        let content_md5 = content_md5::ContentMd5::from_headers(headers)?;
        let has_integrity = streaming_integrity || checksum.is_some() || content_md5.is_declared();
        Ok(Self {
            input,
            buffered: Bytes::new(),
            chunks,
            checksum,
            content_md5,
            length,
            wire_length,
            trailer_seen: false,
            wire_bytes: 0,
            max_wire_bytes,
            has_integrity,
            done: false,
            failure: None,
            metrics: None,
        })
    }

    /// Uses HTTP message framing and applies the operation limit to logical bytes.
    /// # Errors
    /// Rejects malformed framing or an oversized logical payload before storage admission.
    pub fn for_request(
        input: Input,
        parts: &hyper::http::request::Parts,
        verifier: Option<StreamingPayloadVerifier>,
        max_payload: u64,
    ) -> Result<Self, UploadEncodingError> {
        // Signed chunk metadata is outside the payload quota. The decoder requires
        // an exact decoded length and checks it before yielding the final frame.
        let encoded = verifier.is_some();
        let wire_limit = if encoded { u64::MAX } else { max_payload };
        let mut body = Self::new(input, &parts.headers, verifier, wire_limit)?;
        if body.length.is_some_and(|n| n > max_payload) {
            return Err(UploadEncodingError::TooLarge);
        }
        if body.length.is_none()
            && parts.version < hyper::Version::HTTP_2
            && !parts.headers.contains_key("transfer-encoding")
        {
            body.length = Some(0);
            body.wire_length = Some(0);
        }
        Ok(body)
    }

    #[must_use]
    pub const fn decoded_length(&self) -> Option<u64> {
        self.length
    }

    #[must_use]
    pub const fn has_integrity(&self) -> bool {
        self.has_integrity
    }

    #[must_use]
    pub const fn native_handoff_eligible(&self) -> bool {
        self.chunks.is_none() && self.length.is_some()
    }

    #[must_use]
    pub(crate) const fn expected_md5(&self) -> Option<[u8; 16]> {
        self.content_md5.expected()
    }

    /// Native uploads validate MD5 after their independent digest pipe finishes.
    pub fn defer_md5(&mut self) {
        self.content_md5.defer();
    }

    /// # Errors
    /// Rejects a declared Content-MD5 that differs from the completed digest pipe.
    pub fn verify_deferred_md5(&self, digest: [u8; 16]) -> Result<(), UploadEncodingError> {
        self.content_md5.verify_deferred(digest)
    }

    pub(crate) const fn failure(&self) -> Option<UploadEncodingError> {
        self.failure
    }

    #[must_use]
    pub fn with_metrics(mut self, metrics: fn(usize)) -> Self {
        self.metrics = Some(metrics);
        self
    }

    fn finish(&self) -> Result<(), UploadEncodingError> {
        if self.wire_length.is_some_and(|length| length != self.wire_bytes) {
            return Err(UploadEncodingError::Length);
        }
        if let Some(chunks) = &self.chunks {
            chunks.finish()?;
        }
        if let Some(checksum) = &self.checksum {
            checksum.verify()?;
        }
        self.content_md5.verify()?;
        Ok(())
    }
}

impl UploadBody<hyper::body::Incoming> {
    pub(crate) fn enable_native_handoff(
        &mut self,
        parts: &mut hyper::http::request::Parts,
    ) -> Option<std::sync::Arc<crowdb_access_s3::native_buffer::NativeBodyReceiver>> {
        if parts.version >= hyper::Version::HTTP_2 || !self.native_handoff_eligible() {
            return None;
        }
        let deferred = parts
            .extensions
            .remove::<crate::http_receive::DeferredBodyReceiveProvider>()?;
        let receiver = deferred.install(&mut self.input)?;
        receiver.enable_owner_handoff();
        Some(receiver)
    }
}

impl<Input: Body<Data = Bytes> + Unpin> UploadBody<Input> {
    fn poll_data(&mut self, context: &mut Context<'_>) -> Poll<Result<Option<Bytes>, UploadEncodingError>> {
        for _ in 0..64 {
            if !self.buffered.is_empty() {
                if let Some(chunks) = &mut self.chunks {
                    if let Some(bytes) = chunks.next(&mut self.buffered)? {
                        return Poll::Ready(Ok(Some(bytes)));
                    }
                } else {
                    let bytes = self
                        .buffered
                        .split_to(self.buffered.len().min(MAX_RECEIVE_FRAME_BYTES));
                    if let Some(checksum) = &mut self.checksum {
                        checksum.update(&bytes);
                    }
                    return Poll::Ready(Ok(Some(bytes)));
                }
            }
            match std::task::ready!(Pin::new(&mut self.input).poll_frame(context)) {
                Some(Ok(frame)) => {
                    match frame.into_data() {
                        Ok(data) if !self.trailer_seen => self.buffered = data,
                        Ok(_) => return Poll::Ready(Err(UploadEncodingError::Framing)),
                        Err(frame) => {
                            let trailers = frame.into_trailers().map_err(|_| UploadEncodingError::Framing)?;
                            if self.trailer_seen {
                                return Poll::Ready(Err(UploadEncodingError::Framing));
                            }
                            self.trailer_seen = true;
                            checksum::accept_http_trailers(&mut self.checksum, &trailers)?;
                            continue;
                        }
                    }
                    if let Some(metrics) = self.metrics {
                        metrics(self.buffered.len());
                    }
                    self.wire_bytes = self
                        .wire_bytes
                        .checked_add(self.buffered.len() as u64)
                        .ok_or(UploadEncodingError::Length)?;
                    if self.wire_bytes > self.max_wire_bytes {
                        return Poll::Ready(Err(UploadEncodingError::TooLarge));
                    }
                }
                Some(Err(_)) => return Poll::Ready(Err(UploadEncodingError::Transport)),
                None => {
                    self.finish()?;
                    return Poll::Ready(Ok(None));
                }
            }
        }
        context.waker().wake_by_ref();
        Poll::Pending
    }
}

impl<Input: Body<Data = Bytes> + Unpin> Body for UploadBody<Input> {
    type Data = Bytes;
    type Error = UploadEncodingError;

    fn poll_frame(
        self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let body = self.get_mut();
        if body.done {
            return Poll::Ready(None);
        }
        match std::task::ready!(body.poll_data(context)) {
            Ok(Some(bytes)) => {
                body.content_md5.update(&bytes);
                Poll::Ready(Some(Ok(Frame::data(bytes))))
            }
            Ok(None) => {
                body.done = true;
                Poll::Ready(None)
            }
            Err(error) => {
                body.done = true;
                body.failure = Some(error);
                body.buffered = Bytes::new();
                Poll::Ready(Some(Err(error)))
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.done
    }
}

fn header<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>, UploadEncodingError> {
    if headers.get_all(name).iter().count() > 1 {
        return Err(UploadEncodingError::Framing);
    }
    headers
        .get(name)
        .map(|value| value.to_str().map_err(|_| UploadEncodingError::Framing))
        .transpose()
}

fn length_header(headers: &HeaderMap, name: &str) -> Result<Option<u64>, UploadEncodingError> {
    header(headers, name)?
        .map(|value| {
            if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
                return Err(UploadEncodingError::Framing);
            }
            value.parse().map_err(|_| UploadEncodingError::Length)
        })
        .transpose()
}
