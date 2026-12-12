// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use bytes::Bytes;

/// A physical disk-write span. Padding belongs exclusively to this allocation.
#[derive(Clone, Debug)]
pub enum DiskWriteView {
    Data(Bytes),
    Padding(u16),
}

impl DiskWriteView {
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Data(bytes) => bytes.len(),
            Self::Padding(count) => usize::from(*count),
        }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return the prefix, retaining ownership of any remaining suffix.
    ///
    /// # Panics
    /// Panics when the prefix is longer than this view.
    #[must_use]
    pub fn split_to(&mut self, count: usize) -> Self {
        match self {
            Self::Data(bytes) => Self::Data(bytes.split_to(count)),
            Self::Padding(length) => {
                let count = u16::try_from(count).expect("padding prefix fits u16");
                *length = length.checked_sub(count).expect("padding prefix inside view");
                Self::Padding(count)
            }
        }
    }

    /// Canonical disk image used by foreground parity and local backends.
    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        static PADDING: [u8; u16::MAX as usize] = [0; u16::MAX as usize];
        match self {
            Self::Data(bytes) => bytes,
            Self::Padding(count) => Bytes::from_static(&PADDING[..usize::from(count)]),
        }
    }
}
