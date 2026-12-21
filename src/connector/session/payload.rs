//! Immutable bytes with a trustworthy retained-payload upper bound.
use bytes::Bytes;
use std::{
    fmt,
    ops::{Deref, Range},
};

/// The charge follows the entire backing allocation, including after slicing.
/// Storage is private so replacing bytes cannot invalidate accounting provenance.
/// Queue slots and library ownership metadata are accounted separately.
pub struct Payload {
    bytes: Bytes,
    retained_bytes: usize,
}

impl Payload {
    pub fn retained_bytes(&self) -> usize {
        self.retained_bytes
    }

    /// Static storage is conservatively charged at its full original length.
    pub fn from_static(bytes: &'static [u8]) -> Self {
        Self {
            bytes: Bytes::from_static(bytes),
            retained_bytes: bytes.len(),
        }
    }

    /// Explicit bounded fallback for Bytes whose retained backing size is unknown.
    /// This copies content, not merely the handle. Check before allocating; the old
    /// backing and the new copy overlap until this call releases the source.
    pub fn copy_from_bytes(bytes: Bytes, max_bytes: usize) -> Result<Self, PayloadError> {
        if bytes.len() > max_bytes {
            return Err(PayloadError::TooLarge);
        }
        let retained_bytes = bytes.len();
        Ok(Self {
            bytes: Bytes::copy_from_slice(&bytes),
            retained_bytes,
        })
    }

    /// Shared slice with the original allocation charge, never just slice length.
    pub fn slice(&self, range: Range<usize>) -> Result<Self, PayloadError> {
        if range.start > range.end || range.end > self.bytes.len() {
            return Err(PayloadError::InvalidRange);
        }
        Ok(Self {
            bytes: self.bytes.slice(range),
            retained_bytes: self.retained_bytes,
        })
    }

    pub fn as_bytes(&self) -> &Bytes {
        &self.bytes
    }
    pub fn into_bytes(self) -> Bytes {
        self.bytes
    }
}

impl From<Vec<u8>> for Payload {
    /// Moves Vec backing into Bytes without an explicit content copy. Bytes may
    /// allocate ownership metadata when length differs from capacity.
    fn from(bytes: Vec<u8>) -> Self {
        let retained_bytes = bytes.capacity();
        Self {
            bytes: Bytes::from(bytes),
            retained_bytes,
        }
    }
}
impl From<Box<[u8]>> for Payload {
    fn from(bytes: Box<[u8]>) -> Self {
        let retained_bytes = bytes.len();
        Self {
            bytes: Bytes::from(bytes),
            retained_bytes,
        }
    }
}
impl Deref for Payload {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}
impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl fmt::Debug for Payload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Payload")
            .field("len", &self.bytes.len())
            .field("retained_bytes", &self.retained_bytes)
            .finish()
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum PayloadError {
    #[error("payload exceeds copy limit")]
    TooLarge,
    #[error("invalid payload slice")]
    InvalidRange,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn vec_moves_storage_and_slice_preserves_charge() {
        let mut source = Vec::with_capacity(4096);
        source.extend_from_slice(b"abcd");
        let pointer = source.as_ptr();
        let capacity = source.capacity();
        let payload = Payload::from(source);
        assert_eq!(payload.as_ptr(), pointer);
        let slice = payload.slice(1..2).unwrap();
        drop(payload);
        assert_eq!(slice.as_ref(), b"b");
        assert_eq!(slice.retained_bytes(), capacity);
        assert_eq!(slice.as_ptr(), pointer.wrapping_add(1));
    }
    #[test]
    fn unknown_shared_bytes_copy_is_bounded_and_detached() {
        let original = Bytes::from(vec![9; 4096]);
        let view = original.slice(12..16);
        assert!(matches!(
            Payload::copy_from_bytes(view.clone(), 3),
            Err(PayloadError::TooLarge)
        ));
        let payload = Payload::copy_from_bytes(view, 4).unwrap();
        assert_eq!(payload.retained_bytes(), 4);
        assert_ne!(payload.as_ptr(), original.as_ptr().wrapping_add(12));
        assert_eq!(payload.as_ref(), &[9; 4]);
        assert!(payload.slice(3..5).is_err());
    }
    #[test]
    fn empty_and_static_storage() {
        let empty = Payload::from(Vec::with_capacity(64));
        assert_eq!(empty.retained_bytes(), 64);
        assert!(empty.is_empty());
        let fixed = Payload::from_static(b"1234");
        assert_eq!(fixed.slice(0..1).unwrap().retained_bytes(), 4);
        assert_eq!(
            Payload::copy_from_bytes(Bytes::new(), 0)
                .unwrap()
                .retained_bytes(),
            0
        );
    }
}
