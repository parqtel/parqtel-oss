//! A block's index as raw bytes between its last row group and the Parquet footer.
//!
//! The series table and log skip index used to travel as footer key/value text.
//! The footer is read on every open, so the index was held in the footer and
//! cached with it even for a query that never used it. The index now sits in the
//! file body and the footer keeps only a pointer
//! (`{v, offset, length, crc32}`), so the footer stays small.
//!
//! The region formats:
//! - version 1 holds the index's footer text as bytes: the zstd-and-base64 JSON
//!   the footer carried before, about a third larger than raw zstd. Blocks written
//!   by earlier builds carry it;
//! - version 2 holds the zstd payload itself, with no base64. The reader decodes
//!   it back to the same footer text, so callers see no difference. The writer
//!   emits version 2 whenever the index text is zstd-wrapped;
//! - an unknown version is an error, not index text: treating the pointer JSON as
//!   an index would fail the parse and fall back to an unindexed scan silently;
//! - `crc32` is the IEEE CRC-32 (`crc32fast`), not the CRC-32C the plan names, as
//!   no CRC-32C crate is a dependency; it detects damage, which is all it is for;
//! - the footer value under the index key is either a pointer or, in a block
//!   written before regions existed, the index text itself.
//!
//! The region is read and parsed when the block's footer is first loaded and then
//! held with it; it is not read lazily yet.
//!
//! Readers accept both forms. Compaction rewrites an old block into a region as
//! it merges.

use crate::error::{Error, Result};
use parquet::file::metadata::{FileMetaData, ParquetMetaData};
use parquet::file::reader::{ChunkReader, Length};
use serde::{Deserialize, Serialize};

/// Largest index region a reader will allocate for, so a corrupt pointer cannot
/// ask for an unbounded buffer.
const MAX_REGION_BYTES: u64 = 1024 * 1024 * 1024;

/// Largest a region may decompress to, matching the series table's own cap. The
/// decode streams up to this and stops, so a small corrupt region never
/// reserves it.
const MAX_DECOMPRESSED_BYTES: u64 = 512 * 1024 * 1024;

/// Decompresses `bytes`, failing when the output would pass `cap`. Streaming
/// keeps the allocation proportional to the real output, not to the cap.
fn decompress_capped(bytes: &[u8], cap: u64) -> Result<Vec<u8>> {
    use std::io::Read;
    let decoder = zstd::stream::read::Decoder::new(bytes)
        .map_err(|e| Error::Internal(format!("index region zstd: {e}")))?;
    let mut out = Vec::new();
    decoder
        .take(cap + 1)
        .read_to_end(&mut out)
        .map_err(|e| Error::Internal(format!("index region zstd: {e}")))?;
    if out.len() as u64 > cap {
        return Err(Error::Internal(format!(
            "index region decompresses past {cap} bytes"
        )));
    }
    Ok(out)
}

/// Footer value pointing at an index region.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegionPointer {
    /// Region layout version.
    pub v: u32,
    /// File offset of the first region byte.
    pub offset: u64,
    /// Region length in bytes.
    pub length: u64,
    /// CRC-32 of the region bytes.
    pub crc32: u32,
}

/// Region holding the index's footer text as bytes (format 1, the first region
/// layout; the text is the zstd-and-base64 JSON the footer carried before).
pub const REGION_FORMAT_VERSION: u32 = 1;

/// Region holding the index's zstd-compressed JSON with no base64 wrapping
/// (format 2). The reader decodes it back to the same footer text, so callers
/// see no difference.
pub const REGION_ZSTD_VERSION: u32 = 2;

impl RegionPointer {
    /// A pointer to `bytes` written at `offset`, in region format `v`.
    pub fn for_bytes(v: u32, offset: u64, bytes: &[u8]) -> Self {
        Self {
            v,
            offset,
            length: bytes.len() as u64,
            crc32: crc32fast::hash(bytes),
        }
    }

    /// Footer value for this pointer.
    pub fn to_footer_value(&self) -> Result<String> {
        serde_json::to_string(self).map_err(Error::Serde)
    }

    /// The pointer a footer value holds, or `None` when it is not one (legacy
    /// footer text, which the caller then parses as the index itself).
    ///
    /// A pointer of a version this build does not know is an error, not a
    /// `None`: a `None` would make the caller parse the pointer JSON as index
    /// text and fall back to an unindexed scan without saying why.
    pub fn from_footer_value(value: &str) -> Result<Option<Self>> {
        let Ok(pointer) = serde_json::from_str::<Self>(value) else {
            return Ok(None);
        };
        match pointer.v {
            REGION_FORMAT_VERSION | REGION_ZSTD_VERSION => Ok(Some(pointer)),
            v => Err(Error::Internal(format!("unknown index region version {v}"))),
        }
    }

    /// Reads and checks the region from `source`.
    pub fn read<R: ChunkReader>(&self, source: &R, file_len: u64) -> Result<Vec<u8>> {
        let end = self
            .offset
            .checked_add(self.length)
            .ok_or_else(|| Error::Internal("index region range overflows".into()))?;
        if self.length > MAX_REGION_BYTES || end > file_len {
            return Err(Error::Internal(format!(
                "index region {}..{end} does not fit a {file_len} byte file",
                self.offset
            )));
        }
        let bytes = source
            .get_bytes(self.offset, self.length as usize)
            .map_err(|e| Error::Parquet(e.to_string()))?
            .to_vec();
        if crc32fast::hash(&bytes) != self.crc32 {
            return Err(Error::Internal("index region checksum mismatch".into()));
        }
        Ok(bytes)
    }
}

/// The index text a block carries under `key`: read from its region when the
/// footer holds a pointer, or taken from the footer when it holds the text.
///
/// `None` means the block has no such index. An unreadable region is an error,
/// so a caller can fall back to scanning without it.
pub fn index_text<R: ChunkReader + Length>(
    file: &R,
    metadata: &ParquetMetaData,
    key: &str,
) -> Result<Option<String>> {
    index_text_from(file, metadata.file_metadata(), key)
}

/// As [`index_text`], from a block's `FileMetaData`.
pub fn index_text_from<R: ChunkReader + Length>(
    file: &R,
    footer: &FileMetaData,
    key: &str,
) -> Result<Option<String>> {
    let Some(value) = footer
        .key_value_metadata()
        .and_then(|kv| kv.iter().find(|k| k.key == key))
        .and_then(|k| k.value.as_deref())
    else {
        return Ok(None);
    };
    let Some(pointer) = RegionPointer::from_footer_value(value)? else {
        return Ok(Some(value.to_string()));
    };
    let bytes = pointer.read(file, file.len())?;
    let text = match pointer.v {
        REGION_FORMAT_VERSION => bytes,
        REGION_ZSTD_VERSION => decompress_capped(&bytes, MAX_DECOMPRESSED_BYTES)?,
        v => return Err(Error::Internal(format!("unknown index region version {v}"))),
    };
    String::from_utf8(text)
        .map(Some)
        .map_err(|_| Error::Internal("index region is not valid text".into()))
}

/// Test helpers that read an index through the shared reader.
#[cfg(test)]
pub(crate) mod test_support {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use std::fs::File;

    /// The index text of the block at `path` under `key`. For tests that assert
    /// on what a writer produced.
    pub(crate) fn index_text_at(path: &std::path::Path, key: &str) -> Option<String> {
        let file = File::open(path).unwrap();
        let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            file.try_clone().unwrap(),
        )
        .unwrap();
        index_text(&file, builder.metadata(), key).unwrap()
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;

    fn pointer_json(v: u32) -> String {
        serde_json::to_string(&RegionPointer {
            v,
            offset: 0,
            length: 0,
            crc32: 0,
        })
        .unwrap()
    }

    /// Text that is not a pointer is legacy index text, and the caller parses it.
    #[test]
    fn index_text_is_not_a_pointer() {
        assert!(RegionPointer::from_footer_value("zstd+base64:v1:AAAA")
            .unwrap()
            .is_none());
        assert!(RegionPointer::from_footer_value("{\"v\":1,\"start\":[]}")
            .unwrap()
            .is_none());
    }

    /// A region that decompresses past the cap is an error, and a region within it
    /// round-trips.
    #[test]
    fn decompression_is_capped() {
        let raw = vec![7u8; 100_000];
        let packed = zstd::bulk::compress(&raw, 3).unwrap();
        assert_eq!(decompress_capped(&packed, 100_000).unwrap(), raw);
        let err = decompress_capped(&packed, 99_999).unwrap_err();
        assert!(err.to_string().contains("past 99999"), "{err}");
        assert!(decompress_capped(b"not zstd", 1_000).is_err());
    }

    /// An unknown region version is an error. Treating it as text would parse the
    /// pointer JSON as an index, fail, and fall back to an unindexed scan with no
    /// sign of why.
    #[test]
    fn unknown_region_version_is_an_error() {
        assert!(RegionPointer::from_footer_value(&pointer_json(REGION_FORMAT_VERSION)).is_ok());
        assert!(RegionPointer::from_footer_value(&pointer_json(REGION_ZSTD_VERSION)).is_ok());
        let err = RegionPointer::from_footer_value(&pointer_json(99)).unwrap_err();
        assert!(err.to_string().contains("version 99"), "{err}");
    }
}
