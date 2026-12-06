# Copyright 2026-present Gian <crow.db@outlook.com>
# Licensed under the Apache License, Version 2.0.

import os
import time
from base64 import b64encode
from hashlib import sha256
from http.client import HTTPConnection
from io import BytesIO
from urllib.parse import urlsplit
from zlib import crc32

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def signed_chunks(auth, request, payload, corrupt):
    previous = request.headers["Authorization"].rsplit("Signature=", 1)[1]
    timestamp = request.headers["X-Amz-Date"]
    scope = auth.credential_scope(request)
    empty_hash = sha256(b"").hexdigest()
    trailer = request.headers.get("x-amz-trailer")

    def sign(algorithm, suffix, stage):
        nonlocal previous
        previous = auth.signature("\n".join([algorithm, timestamp, scope, previous, suffix]), request)
        return previous if stage != corrupt else "0" * 64

    wire = bytearray()
    for stage, data in [("first", payload[:32768]), ("second", payload[32768:]), ("terminal", b"")]:
        signature = sign("AWS4-HMAC-SHA256-PAYLOAD", f"{empty_hash}\n{sha256(data).hexdigest()}", stage)
        wire.extend(f"{len(data):x};chunk-signature={signature}\r\n".encode())
        if data:
            wire.extend(data + b"\r\n")
    if trailer:
        checksum = b64encode(crc32(payload).to_bytes(4, "big")).decode()
        field = f"{trailer}:{checksum}"
        signature = sign("AWS4-HMAC-SHA256-TRAILER", sha256((field + "\n").encode()).hexdigest(), "trailer")
        wire.extend(f"{field}\r\nx-amz-trailer-signature:{signature}\r\n".encode())
    return bytes(wire) + b"\r\n"


class DefaultClientCases:
    def default_client(self):
        return boto3.client("s3", endpoint_url=self.endpoint, region_name="us-east-1",
                            aws_access_key_id=os.environ["CROWDB_S3_E2E_ACCESS_KEY"],
                            aws_secret_access_key=os.environ["CROWDB_S3_E2E_SECRET_KEY"],
                            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}))

    def test_default_boto3_checksums_and_multipart(self):
        client = self.default_client()
        observed = []
        def record(request, **kwargs):
            # Retain only checksum declarations, never auth or complete headers.
            observed.append((request.headers.get("x-amz-sdk-checksum-algorithm"),
                             request.headers.get("x-amz-checksum-crc32")))
        client.meta.events.register("before-send.s3.PutObject", record)
        client.meta.events.register("before-send.s3.UploadPart", record)
        bucket = self.bucket + "-default"
        payload = bytes(range(256)) * (48 * 1024)
        client.create_bucket(Bucket=bucket)
        for key, body in [("ordinary", payload[:65537]), ("fragmented", BytesIO(payload))]:
            client.put_object(Bucket=bucket, Key=key, Body=body)
        client.upload_fileobj(BytesIO(payload), bucket, "multipart")
        self.assertTrue(observed)
        self.assertTrue(all(algorithm == b"CRC32" and value for algorithm, value in observed), observed)
        for key in ["fragmented", "multipart"]:
            self.assertEqual(client.get_object(Bucket=bucket, Key=key)["Body"].read(), payload)
        with self.assertRaises(ClientError) as bad:
            client.put_object(Bucket=bucket, Key="ordinary", Body=b"corrupt", ChecksumCRC32="AAAAAA==")
        self.assertEqual(bad.exception.response["Error"]["Code"], "BadDigest")
        for malformed in ["invalid", "YQ=="]:
            status, _, error = self.signed_http("PUT", f"/{bucket}/ordinary", b"corrupt",
                                               {"Content-MD5": malformed})
            self.assertEqual(status, 400)
            self.assertIn(b"<Code>InvalidDigest</Code>", error)
        self.assertEqual(client.get_object(Bucket=bucket, Key="ordinary")["Body"].read(), payload[:65537])
        client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": key} for key in
                              ["ordinary", "fragmented", "multipart"]]})
        client.delete_bucket(Bucket=bucket)

    def presigned_http(self, method, url, body=None):
        parsed = urlsplit(url)
        connection = HTTPConnection(parsed.hostname, parsed.port, timeout=15)
        try:
            connection.request(method, parsed.path + "?" + parsed.query, body=body)
            response = connection.getresponse()
            return response.status, response.read()
        finally:
            connection.close()

    def test_presigned_transfers_tamper_and_expiry(self):
        client = self.default_client()
        bucket = self.bucket + "-presign"
        client.create_bucket(Bucket=bucket)
        params = {"Bucket": bucket, "Key": "exact/%25+\u8fb9\u754c"}
        put = client.generate_presigned_url("put_object", Params=params, ExpiresIn=60)
        self.assertEqual(self.presigned_http("PUT", put, b"presigned bytes")[0], 200)
        get = client.generate_presigned_url("get_object", Params=params, ExpiresIn=60)
        self.assertEqual(self.presigned_http("GET", get), (200, b"presigned bytes"))
        self.assertEqual(self.presigned_http("GET", get + "&tampered=1")[0], 403)
        expired = client.generate_presigned_url("get_object", Params=params, ExpiresIn=1)
        time.sleep(2)
        self.assertEqual(self.presigned_http("GET", expired)[0], 403)
        client.delete_object(**params)
        client.delete_bucket(Bucket=bucket)

    def test_aws_chunked_trailers_are_verified_before_publication(self):
        bucket = self.bucket + "-trailers"
        self.client.create_bucket(Bucket=bucket)
        payload = b"chunked trailer payload" * 5001
        checksum = b64encode(crc32(payload).to_bytes(4, "big"))
        wire = (f"{len(payload):x}\r\n".encode() + payload + b"\r\n0\r\n"
                + b"x-amz-checksum-crc32:" + checksum + b"\r\n\r\n")
        headers = {"x-amz-content-sha256": "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
                   "Content-Encoding": "aws-chunked", "x-amz-trailer": "x-amz-checksum-crc32",
                   "x-amz-decoded-content-length": str(len(payload))}
        status, _, response = self.signed_http("PUT", f"/{bucket}/selected", wire, headers,
                                              slow_chunk_size=8192)
        self.assertEqual(status, 200, response)
        status, _, response = self.signed_http("PUT", f"/{bucket}/selected", wire, headers,
                                              outer_chunked=True)
        self.assertEqual(status, 200, response)
        for length in (len(payload) - 1, len(payload) + 1, None):
            claimed = headers.copy()
            if length is None:
                del claimed["x-amz-decoded-content-length"]
            else:
                claimed["x-amz-decoded-content-length"] = str(length)
            status, _, _ = self.signed_http("PUT", f"/{bucket}/selected", wire, claimed,
                                           outer_chunked=True)
            self.assertEqual(status, 403 if length is None else 400)
            self.assertEqual(self.client.get_object(Bucket=bucket, Key="selected")["Body"].read(), payload)
        for trailer in (False, True):
            signed = headers.copy()
            signed["x-amz-content-sha256"] = "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" + ("-TRAILER" if trailer else "")
            if not trailer:
                del signed["x-amz-trailer"]
            for corrupt in ([None, "second", "terminal", "trailer"] if trailer else [None, "first", "terminal"]):
                candidate = payload if corrupt is None else bytes(reversed(payload))
                status, _, response = self.signed_http(
                    "PUT", f"/{bucket}/selected", candidate, signed, outer_chunked=True,
                    encode_signed_body=lambda auth, request, data: signed_chunks(auth, request, data, corrupt))
                if corrupt is None:
                    self.assertEqual(status, 200, response)
                else:
                    self.assertIn(status, (400, 403), response)
                self.assertEqual(self.client.get_object(Bucket=bucket, Key="selected")["Body"].read(), payload)
        status, _, _ = self.signed_http("GET", f"/{bucket}/selected", wire, headers)
        self.assertEqual(status, 403)
        status, _, _ = self.signed_http("PUT", f"/{bucket}-forbidden", wire, headers)
        self.assertEqual(status, 400)
        with self.assertRaises(ClientError) as missing:
            self.client.head_bucket(Bucket=bucket + "-forbidden")
        self.assertEqual(missing.exception.response["ResponseMetadata"]["HTTPStatusCode"], 404)
        for bad in [wire.replace(checksum, b"AAAAAA=="), wire[:-3], wire + b"suffix"]:
            status, _, _ = self.signed_http("PUT", f"/{bucket}/selected", bad, headers)
            self.assertEqual(status, 400)
            self.assertEqual(self.client.get_object(Bucket=bucket, Key="selected")["Body"].read(), payload)
        self.client.delete_object(Bucket=bucket, Key="selected")
        self.client.delete_bucket(Bucket=bucket)
