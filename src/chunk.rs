//! JFR binary header parsing -- port of `exporter/chunk.go`.
//!
//! Constants and behavior match the Go implementation exactly.
//! File I/O is synchronous (`std::fs`) -- same justification as Go:
//! reads are small (<=65 bytes) on a local emptyDir volume.
//!
//! **Platform:** Uses `std::os::unix::fs::FileExt::read_exact_at` for
//! positioned reads. Target is linux/musl (Alpine). Not portable to
//! non-Unix platforms without a `seek`+`read_exact` fallback.
use anyhow::{Context, Result};
use std::os::unix::fs::FileExt;
use std::path::Path;

pub const HEADER_MIN_SIZE: u64 = 65;
pub const CHUNK_SIZE_OFFSET: u64 = 8;
pub const START_TIME_OFFSET: u64 = 32;
const FILE_STATE_OFFSET: u64 = 64;
pub const NS_PER_SEC: i64 = 1_000_000_000;
pub const FAILED_RETRY_AFTER_MS: i64 = 10 * 60 * 1000;

/// Returns the filename without its last extension.
///
// Note: Doc tests are omitted because `exporter` is a binary crate.
// Behavior is verified by the #[test] functions below
// (stem_of_single_extension, stem_of_multiple_dots, etc.).
pub fn stem_of(path: &Path) -> String {
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("");
    match name.rfind('.') {
        Some(dot) if dot > 0 => name[..dot].to_string(),
        _ => name.to_string(),
    }
}

/// Reads the big-endian u64 start timestamp (nanoseconds since epoch)
/// at JFR header offset 32.
pub fn start_time_ns(path: &Path) -> Result<i64> {
    let f = std::fs::File::open(path)
        .with_context(|| format!("failed to open {}", path.display()))?;
    let mut buf = [0u8; 8];
    f.read_exact_at(&mut buf, START_TIME_OFFSET)
        .with_context(|| format!("short read at offset {START_TIME_OFFSET} in {}", path.display()))?;
    Ok(i64::from_be_bytes(buf))
}

/// Returns true only when the JFR chunk is fully written and closed.
///
/// Both conditions must hold:
/// 1. State byte (offset 64) == 0x00 -- JVM marks COMPLETE on close.
/// 2. Declared chunk size (u64 at offset 8) == actual file size.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap
)]
pub fn is_closed(path: &Path) -> bool {
    let Ok(f) = std::fs::File::open(path) else {
        return false;
    };
    let Ok(metadata) = f.metadata() else {
        return false;
    };
    if metadata.len() < HEADER_MIN_SIZE {
        return false;
    }
    let mut buf = [0u8; HEADER_MIN_SIZE as usize];
    if f.read_exact_at(&mut buf, 0).is_err() {
        return false;
    }
    let chunk_size = i64::from_be_bytes(
        buf[CHUNK_SIZE_OFFSET as usize..][..8]
            .try_into()
            .expect("HEADER_MIN_SIZE >= 65 ensures buf[8..16] is valid"),
    );
    buf[FILE_STATE_OFFSET as usize] == 0x00 && chunk_size == metadata.len() as i64
}

/// Async wrapper around `is_closed` for use in async contexts.
/// Offloads the (small) header read to a blocking thread so it never
/// stalls the tokio runtime.
pub async fn is_closed_async(path: &Path) -> bool {
    let p = path.to_path_buf();
    tokio::task::spawn_blocking(move || is_closed(&p))
        .await
        .unwrap_or(false)
}

/// Returns true if either `<stem>.uploaded` or `<stem>.failed` exists alongside path.
pub fn has_marker(path: &Path) -> bool {
    let stem = stem_of(path);
    let dir = path.parent().unwrap_or(Path::new("."));
    dir.join(format!("{stem}.uploaded")).exists() || dir.join(format!("{stem}.failed")).exists()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Write a JFR header with given state byte, chunk size, and start time.
    /// Pads or truncates to at least `HEADER_MIN_SIZE` bytes.
    fn write_jfr_header(path: &std::path::Path, state_byte: u8, chunk_size: u64, start_time: i64) {
        let min_size: usize = HEADER_MIN_SIZE.try_into().unwrap();
        let chunk_off: usize = CHUNK_SIZE_OFFSET.try_into().unwrap();
        let time_off: usize = START_TIME_OFFSET.try_into().unwrap();
        let state_off: usize = FILE_STATE_OFFSET.try_into().unwrap();
        let mut buf = vec![0u8; min_size];
        // chunk size at offset 8
        buf[chunk_off..chunk_off + 8]
            .copy_from_slice(&chunk_size.to_be_bytes());
        // start time at offset 32
        buf[time_off..time_off + 8]
            .copy_from_slice(&start_time.to_be_bytes());
        // state byte at offset 64
        buf[state_off] = state_byte;
        std::fs::write(path, &buf).unwrap();
    }

    // ---- stem_of ----

    #[test]
    fn stem_of_single_extension() {
        assert_eq!(stem_of(Path::new("/jfr/chunk.jfr")), "chunk");
    }

    #[test]
    fn stem_of_multiple_dots() {
        assert_eq!(stem_of(Path::new("/jfr/hot.spot.pid.jfr")), "hot.spot.pid");
    }

    #[test]
    fn stem_of_no_extension() {
        assert_eq!(stem_of(Path::new("/jfr/chunk")), "chunk");
    }

    #[test]
    fn stem_of_dotfile() {
        // Files starting with dot: last dot is the leading one, so no stem.
        assert_eq!(stem_of(Path::new("/jfr/.hidden")), ".hidden");
    }

    // ---- start_time_ns ----

    #[test]
    fn start_time_ns_reads_correct_value() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.jfr");
        let expected: i64 = 1_700_000_000_000_000_000;
        write_jfr_header(&path, 0x00, HEADER_MIN_SIZE, expected);
        let result = start_time_ns(&path).unwrap();
        assert_eq!(result, expected);
    }

    #[test]
    fn start_time_ns_file_too_short() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("short.jfr");
        std::fs::write(&path, [0u8; 20]).unwrap(); // < 40 bytes
        assert!(start_time_ns(&path).is_err());
    }

    #[test]
    fn start_time_ns_missing_file() {
        assert!(start_time_ns(Path::new("/nonexistent/path.jfr")).is_err());
    }

    // ---- is_closed ----

    #[test]
    fn is_closed_valid_closed_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("closed.jfr");
        write_jfr_header(&path, 0x00, HEADER_MIN_SIZE, 1_700_000_000_000_000_000);
        assert!(is_closed(&path));
    }

    #[test]
    fn is_closed_nonzero_state_byte() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("open.jfr");
        write_jfr_header(&path, 0x01, HEADER_MIN_SIZE, 1_700_000_000_000_000_000);
        assert!(!is_closed(&path));
    }

    #[test]
    fn is_closed_size_mismatch() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mismatch.jfr");
        // Declare chunk size 1000, but write only HEADER_MIN_SIZE bytes
        write_jfr_header(&path, 0x00, 1000, 1_700_000_000_000_000_000);
        assert!(!is_closed(&path));
    }

    #[test]
    fn is_closed_file_too_short() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tiny.jfr");
        std::fs::write(&path, [0u8; 30]).unwrap(); // < 65 bytes
        assert!(!is_closed(&path));
    }

    #[test]
    fn is_closed_missing_file() {
        assert!(!is_closed(Path::new("/nonexistent.jfr")));
    }

    // ---- golden JFR conformance (real JVM output) ----

    /// Byte-exact assertions against a real JVM-written recording, committed
    /// at testdata/golden.jfr (OpenJDK 25, `java -XX:StartFlightRecording`
    /// with dumponexit, so the file is one complete chunk). Pins the header
    /// layout this module parses: if a JDK changes these offsets, this fails
    /// long before production does.
    #[test]
    fn golden_jfr_chunk_header_conformance() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("testdata/golden.jfr");
        let data = std::fs::read(&path).expect("golden fixture should exist");

        // Real JFR chunk magic is "FLR\0".
        assert_eq!(&data[0..4], &[0x46, 0x4c, 0x52, 0x00]);
        // Declared chunk size (offset 8) equals the file size for a
        // complete single-chunk recording.
        let declared = i64::from_be_bytes(data[8..16].try_into().unwrap());
        assert_eq!(declared, data.len() as i64);
        // Recording start time in nanoseconds (offset 32) — embedded
        // generation-time constant keeps this deterministic.
        let start = i64::from_be_bytes(data[32..40].try_into().unwrap());
        assert_eq!(start, 1_797_358_724_201_450_000);
        // State byte (offset 64) is 0x00 (COMPLETE) once the JVM closes it.
        assert_eq!(data[64], 0x00);

        // The parsing functions must agree with the raw bytes.
        assert!(is_closed(&path), "a complete single-chunk recording must be closed");
        assert_eq!(start_time_ns(&path).unwrap(), start);
    }

    // ---- has_marker ----

    #[test]
    fn has_marker_uploaded_present() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chunk.jfr");
        std::fs::write(&path, []).unwrap();
        std::fs::write(dir.path().join("chunk.uploaded"), []).unwrap();
        assert!(has_marker(&path));
    }

    #[test]
    fn has_marker_failed_present() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chunk.jfr");
        std::fs::write(&path, []).unwrap();
        std::fs::write(dir.path().join("chunk.failed"), []).unwrap();
        assert!(has_marker(&path));
    }

    #[test]
    fn has_marker_neither_present() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chunk.jfr");
        std::fs::write(&path, []).unwrap();
        assert!(!has_marker(&path));
    }

    #[test]
    fn has_marker_chunk_not_present() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gone.jfr");
        // Don't create the chunk file, only the marker
        std::fs::write(dir.path().join("gone.uploaded"), []).unwrap();
        // has_marker doesn't check chunk existence, so it still returns true
        assert!(has_marker(&path));
    }
}
