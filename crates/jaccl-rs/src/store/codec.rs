//! The byte encoding of store frames and of the values channel sets
//! publish: little-endian integers, `u16`-length strings (keys) and
//! `u32`-length byte strings.

use crate::error::{Error, Result};

/// Longest key.
pub const MAX_KEY: usize = 1024;
/// Longest value.
pub const MAX_VALUE: usize = 1 << 20;

pub fn malformed() -> Error {
    Error::Protocol("store: malformed frame".into())
}

/// Builds a frame's payload.
#[derive(Default)]
pub struct Out(pub Vec<u8>);

impl Out {
    pub fn u8(mut self, value: u8) -> Self {
        self.0.push(value);
        self
    }
    pub fn u16(mut self, value: u16) -> Self {
        self.0.extend_from_slice(&value.to_le_bytes());
        self
    }
    pub fn u32(mut self, value: u32) -> Self {
        self.0.extend_from_slice(&value.to_le_bytes());
        self
    }
    pub fn u64(mut self, value: u64) -> Self {
        self.0.extend_from_slice(&value.to_le_bytes());
        self
    }
    /// At most [`MAX_KEY`] bytes (cut on a character boundary), the
    /// decoder's limit.
    pub fn str(self, value: &str) -> Self {
        let mut end = value.len().min(MAX_KEY);
        while !value.is_char_boundary(end) {
            end -= 1;
        }
        let len = u16::try_from(end).unwrap_or(u16::MAX);
        let mut out = self.u16(len);
        out.0.extend_from_slice(&value.as_bytes()[..end]);
        out
    }
    pub fn bytes(self, value: &[u8]) -> Self {
        let len = u32::try_from(value.len()).unwrap_or(u32::MAX);
        let mut out = self.u32(len);
        out.0.extend_from_slice(value);
        out
    }
}

/// Reads a frame's payload.
pub struct In<'a>(pub &'a [u8]);

impl In<'_> {
    pub fn take(&mut self, n: usize) -> Result<&[u8]> {
        if self.0.len() < n {
            return Err(malformed());
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Ok(head)
    }
    pub fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(
            self.take(2)?.try_into().map_err(|_| malformed())?,
        ))
    }
    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?.try_into().map_err(|_| malformed())?,
        ))
    }
    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().map_err(|_| malformed())?,
        ))
    }
    pub fn str(&mut self) -> Result<String> {
        let len = usize::from(self.u16()?);
        if len > MAX_KEY {
            return Err(malformed());
        }
        String::from_utf8(self.take(len)?.to_vec()).map_err(|_| malformed())
    }
    pub fn bytes(&mut self) -> Result<Vec<u8>> {
        let len = usize::try_from(self.u32()?).map_err(|_| malformed())?;
        if len > MAX_VALUE {
            return Err(malformed());
        }
        Ok(self.take(len)?.to_vec())
    }
}
