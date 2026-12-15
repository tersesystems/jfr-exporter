//! JFR chunk scanner -- port of `exporter/scanner.go`.
//!
//! Scans a JFR directory for closed chunks, drives backfill on toggle-on,
//! continuous tail upload on each tick, and marker sweep for cleanup.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{Mutex, Semaphore};
use tracing::{debug, info, trace, warn};

use crate::chunk;
use crate::uploader::Uploader;

const MAX_KNOWN_MARKED: usize = 10_000;

pub struct Scanner {
    jfr_dir: PathBuf,
    uploader: Arc<Uploader>,
    workers: usize,
    known_marked: Mutex<HashSet<PathBuf>>,
}

impl Scanner {
    pub fn new(jfr_dir: PathBuf, uploader: Arc<Uploader>, workers: usize) -> Self {
        assert!(workers > 0, "workers must be >= 1 (got {workers})");
        Self {
            jfr_dir,
            uploader,
            workers,
            known_marked: Mutex::new(HashSet::new()),
        }
    }

    /// Backfill uploads closed, unmarked chunks whose start timestamp falls within
    /// `[reference_time_ms - lookback_seconds * 1000, reference_time_ms]`.
    pub async fn backfill(&self, lookback_seconds: i64, reference_time_ms: i64) {
        info!(lookback_seconds, reference_time_ms, "backfill");

        let ref_ns = reference_time_ms * (chunk::NS_PER_SEC / 1_000);
        let cutoff_ns = ref_ns - lookback_seconds * chunk::NS_PER_SEC;

        let mut candidates: Vec<(i64, PathBuf)> = Vec::new();

        match Self::walk_jfr_dir(&self.jfr_dir).await {
            Ok(files) => {
                for path in files {
                    if chunk::has_marker(&path) || !chunk::is_closed(&path) {
                        continue;
                    }
                    match chunk::start_time_ns(&path) {
                        Ok(ts) if ts >= cutoff_ns && ts <= ref_ns => {
                            candidates.push((ts, path));
                        }
                        Ok(_) => {} // outside window
                        Err(e) => {
                            warn!(path = %path.display(), error = %e, "cannot read start time");
                        }
                    }
                }
            }
            Err(e) => {
                warn!(dir = %self.jfr_dir.display(), error = %e, "cannot walk JFR dir");
                return;
            }
        }

        if candidates.is_empty() {
            info!("backfill complete: no candidates");
            return;
        }

        // Sort ascending by start time (matching Go behavior)
        candidates.sort_by_key(|(ts, _)| *ts);
        let count = candidates.len();

        let sem = Arc::new(Semaphore::new(self.workers));
        let mut handles = Vec::new();

        for (_, path) in candidates {
            let uploader = self.uploader.clone();
            let sem = sem.clone();
            handles.push(tokio::spawn(async move {
                let _permit = sem.acquire().await;
                uploader.upload(&path).await;
            }));
        }

        // Invariant: one spawned task per candidate chunk.
        debug_assert!(
            handles.len() == count,
            "backfill handle accounting: spawned={} != candidates={count}",
            handles.len(),
        );

        for h in handles {
            let _ = h.await;
        }

        info!(count, "backfill complete");
    }

    /// Walks `jfr_dir` once, uploads new chunks if enabled, and sweeps markers.
    pub async fn tick(&self, enabled: bool) {
        let (jfr_files, marker_files) = match Self::walk_dir(&self.jfr_dir).await {
            Ok(files) => files,
            Err(e) => {
                warn!(dir = %self.jfr_dir.display(), error = %e, "tick walk error");
                return;
            }
        };

        // Build set of chunk paths that currently have markers on disk.
        let marked = markers_to_chunk_set(&marker_files);

        // Prune cache: keep only chunks whose markers still exist on disk.
        // Then add all currently-marked chunks.
        let known = {
            let mut cache = self.known_marked.lock().await;
            cache.retain(|k| marked.contains(k));
            for k in &marked {
                cache.insert(k.clone());
            }
            // Cap at MAX_KNOWN_MARKED
            enforce_known_marked_cap(&mut cache);
            cache.clone()
        };

        let mut uploaded = 0u64;
        let mut skipped_open = 0u64;
        let mut skipped_marked = 0u64;

        if enabled {
            let mut handles = Vec::new();
            let sem = Arc::new(Semaphore::new(self.workers));

            for chunk_path in &jfr_files {
                if known.contains(chunk_path) || marked.contains(chunk_path) {
                    trace!(path = %chunk_path.display(), "tick: skipping already-marked chunk");
                    skipped_marked += 1;
                    continue;
                }
                // Offload the header peek so it never blocks the runtime.
                if !chunk::is_closed_async(chunk_path).await {
                    trace!(path = %chunk_path.display(), "tick: skipping open chunk");
                    skipped_open += 1;
                    continue;
                }
                let up = self.uploader.clone();
                let sem = Arc::clone(&sem);
                let p = chunk_path.clone();
                handles.push(tokio::spawn(async move {
                    let _permit = sem.acquire().await;
                    up.upload(&p).await;
                }));
            }

            uploaded = handles.len() as u64;
            for h in handles {
                let _ = h.await;
            }

            // Invariant: every JFR file in the walk is accounted for.
            debug_assert!(
                uploaded + skipped_open + skipped_marked == jfr_files.len() as u64,
                "tick chunk accounting: uploaded={uploaded} + skipped_open={skipped_open} + skipped_marked={skipped_marked} != jfr_files={}",
                jfr_files.len(),
            );
        }

        if uploaded > 0 || !jfr_files.is_empty() {
            info!(
                jfr = jfr_files.len(),
                markers = marker_files.len(),
                uploaded,
                skipped_open,
                skipped_marked,
                enabled,
                "tick"
            );
        }

        self.sweep_markers(&marker_files).await;
    }

    /// Removes orphan markers (chunk deleted) and stale `.failed` markers (>10 min old).
    async fn sweep_markers(&self, markers: &[PathBuf]) {
        let now_ms = crate::now_ms();

        for marker in markers {
            let chunk_path = marker_to_chunk_path(marker);

            // Orphan: chunk file no longer exists
            if !tokio::fs::try_exists(&chunk_path).await.unwrap_or(false) {
                if tokio::fs::remove_file(marker).await.is_ok() {
                    debug!(name = %marker.display(), "deleted orphan marker");
                    let mut cache = self.known_marked.lock().await;
                    cache.remove(&chunk_path);
                }
                continue;
            }

            // Stale .failed marker (>10 min old)
            if marker.extension().is_some_and(|e| e == "failed") {
                if let Ok(meta) = tokio::fs::metadata(marker).await {
                    if let Ok(mod_time) = meta.modified() {
                        let mod_ms: i64 = mod_time
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis()
                            .try_into()
                            .unwrap_or(0);
                        let age_ms = now_ms - mod_ms;
                        if age_ms >= chunk::FAILED_RETRY_AFTER_MS
                            && tokio::fs::remove_file(marker).await.is_ok()
                        {
                            info!(name = %marker.display(), "cleared stale .failed marker for retry");
                            let mut cache = self.known_marked.lock().await;
                            cache.remove(&chunk_path);
                        }
                    }
                }
            }
        }
    }

    // -- helpers --

    /// Walks jfr_dir recursively and returns (jfr_files, marker_files).
    /// JFR writes chunks in timestamped subdirectories (e.g. `2026_06_13_16_27_15_1/file.jfr`),
    /// so we must walk into those directories.
    async fn walk_dir(dir: &Path) -> anyhow::Result<(Vec<PathBuf>, Vec<PathBuf>)> {
        let mut jfr = Vec::new();
        let mut markers = Vec::new();
        Self::walk_dir_impl(dir, &mut jfr, &mut markers).await?;
        Ok((jfr, markers))
    }

    async fn walk_dir_impl(
        dir: &Path,
        jfr: &mut Vec<PathBuf>,
        markers: &mut Vec<PathBuf>,
    ) -> anyhow::Result<()> {
        let mut entries = tokio::fs::read_dir(dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if entry.file_type().await?.is_dir() {
                Box::pin(Self::walk_dir_impl(&path, jfr, markers)).await?;
                continue;
            }
            match path.extension().and_then(|e| e.to_str()) {
                Some("jfr") => jfr.push(path),
                Some("uploaded" | "failed") => markers.push(path),
                _ => {}
            }
        }
        Ok(())
    }

    /// Walks jfr_dir recursively returning only .jfr files.
    async fn walk_jfr_dir(dir: &Path) -> anyhow::Result<Vec<PathBuf>> {
        let mut files = Vec::new();
        Self::walk_jfr_dir_impl(dir, &mut files).await?;
        Ok(files)
    }

    async fn walk_jfr_dir_impl(dir: &Path, files: &mut Vec<PathBuf>) -> anyhow::Result<()> {
        let mut entries = tokio::fs::read_dir(dir).await?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if entry.file_type().await?.is_dir() {
                Box::pin(Self::walk_jfr_dir_impl(&path, files)).await?;
                continue;
            }
            if path.extension().is_some_and(|e| e == "jfr") {
                files.push(path);
            }
        }
        Ok(())
    }
}

/// Enforces the cap on `known_marked` by evicting entries beyond `MAX_KNOWN_MARKED`.
fn enforce_known_marked_cap(cache: &mut HashSet<PathBuf>) {
    while cache.len() > MAX_KNOWN_MARKED {
        let key = cache.iter().next().cloned().unwrap();
        cache.remove(&key);
    }
    debug_assert!(cache.len() <= MAX_KNOWN_MARKED);
}

/// Given marker files, compute the set of corresponding chunk paths.
fn markers_to_chunk_set(markers: &[PathBuf]) -> HashSet<PathBuf> {
    markers
        .iter()
        .map(|m| marker_to_chunk_path(m))
        .collect()
}

/// Maps `{stem}.uploaded` or `{stem}.failed` -> `{stem}.jfr`.
///
/// # Panics (debug only)
/// Panics if the marker path does not end with `.uploaded` or `.failed`.
fn marker_to_chunk_path(marker: &Path) -> PathBuf {
    debug_assert!(
        marker.extension().is_some_and(|e| e == "uploaded" || e == "failed"),
        "marker_to_chunk_path called on non-marker path: {}",
        marker.display(),
    );
    let stem = marker
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    // strip the `.uploaded`/`.failed` extension relative to the full name with two dots
    let name = marker.file_name().and_then(|n| n.to_str()).unwrap_or("");
    if let Some(dot) = name.rfind('.') {
        let base = &name[..dot];
        marker.with_file_name(format!("{base}.jfr"))
    } else {
        marker.with_file_name(format!("{stem}.jfr"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk;
    use crate::uploader::S3Putter;
    use std::fs::File;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, SystemTime};

    // ── helpers ──

    struct CountS3 {
        count: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl S3Putter for CountS3 {
        async fn put_object(
            &self,
            _bucket: &str,
            _key: &str,
            _body: Vec<u8>,
            _service: &str,
            _pod: &str,
        ) -> Result<(), String> {
            self.count.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn make_count_uploader(count: Arc<AtomicUsize>) -> Uploader {
        Uploader::new(
            Box::new(CountS3 { count }),
            "test-bucket".into(),
            "jfr-raw".into(),
            "test-svc".into(),
            "test-pod".into(),
            false,
            3,
            1000.0,
            30000.0,
            None,
        )
    }

    /// Writes a minimal closed JFR header to `dir/name` with the given start time.
    /// The chunk size equals the file size (HEADER_MIN_SIZE bytes) and state byte is 0x00,
    /// so `chunk::is_closed` returns true.
    fn create_closed_jfr(dir: &Path, name: &str, start_time_ns: i64) -> PathBuf {
        let path = dir.join(name);
        let header_size: u64 = chunk::HEADER_MIN_SIZE;
        let mut buf = vec![0u8; usize::try_from(header_size).unwrap()];
        // chunk size at offset 8
        buf[8..16].copy_from_slice(&header_size.to_be_bytes());
        // start time at offset 32
        buf[32..40].copy_from_slice(&start_time_ns.to_be_bytes());
        // state byte = 0x00 (COMPLETE / closed) at offset 64
        buf[64] = 0x00;
        std::fs::write(&path, &buf).unwrap();
        path
    }

    // ── marker_to_chunk_path ──

    #[test]
    fn test_marker_to_chunk_path_uploaded() {
        let marker = Path::new("/jfr/chunk.uploaded");
        let chunk = marker_to_chunk_path(marker);
        assert_eq!(chunk, Path::new("/jfr/chunk.jfr"));
    }

    #[test]
    fn test_marker_to_chunk_path_failed() {
        let marker = Path::new("/jfr/chunk.failed");
        let chunk = marker_to_chunk_path(marker);
        assert_eq!(chunk, Path::new("/jfr/chunk.jfr"));
    }

    #[test]
    fn test_marker_to_chunk_path_multiple_dots() {
        let marker = Path::new("/jfr/hot.spot.pid.uploaded");
        let chunk = marker_to_chunk_path(marker);
        assert_eq!(chunk, Path::new("/jfr/hot.spot.pid.jfr"));
    }

    #[test]
    #[should_panic(expected = "non-marker path")]
    fn test_marker_to_chunk_path_non_marker_panics_in_debug() {
        let marker = Path::new("/jfr/chunk.jfr");
        let _ = marker_to_chunk_path(marker); // debug_assert! fires here
    }

    #[test]
    fn test_markers_to_chunk_set() {
        let markers = vec![
            PathBuf::from("/jfr/a.uploaded"),
            PathBuf::from("/jfr/b.failed"),
        ];
        let set = markers_to_chunk_set(&markers);
        assert!(set.contains(Path::new("/jfr/a.jfr")));
        assert!(set.contains(Path::new("/jfr/b.jfr")));
        assert_eq!(set.len(), 2);
    }

    // ── enforce_known_marked_cap (AC6.8) ──

    #[test]
    fn enforce_known_marked_cap_trims_to_max() {
        let mut set: HashSet<PathBuf> = (0..15_000)
            .map(|i| PathBuf::from(format!("chunk_{i}.jfr")))
            .collect();
        enforce_known_marked_cap(&mut set);
        assert!(set.len() <= MAX_KNOWN_MARKED);
    }

    #[test]
    fn enforce_known_marked_cap_stays_bounded_across_multiple_cycles() {
        let mut set: HashSet<PathBuf> = HashSet::new();
        // Cycle 1: insert 12K, cap
        for i in 0..12_000 {
            set.insert(PathBuf::from(format!("chunk_{i}.jfr")));
        }
        enforce_known_marked_cap(&mut set);
        assert!(set.len() <= MAX_KNOWN_MARKED, "cycle 1 cap failed");

        // Cycle 2: insert 8K more (some duplicates + new), cap
        for i in 5_000..13_000 {
            set.insert(PathBuf::from(format!("chunk_{i}.jfr")));
        }
        enforce_known_marked_cap(&mut set);
        assert!(set.len() <= MAX_KNOWN_MARKED, "cycle 2 cap failed");

        // Cycle 3: insert 20K fresh entries, cap
        for i in 100_000..120_000 {
            set.insert(PathBuf::from(format!("chunk_{i}.jfr")));
        }
        enforce_known_marked_cap(&mut set);
        assert!(set.len() <= MAX_KNOWN_MARKED, "cycle 3 cap failed");

        // Cycle 4: insert just 1 entry, cap should still hold
        set.insert(PathBuf::from("one_more.jfr"));
        enforce_known_marked_cap(&mut set);
        assert!(set.len() <= MAX_KNOWN_MARKED, "cycle 4 cap failed");
    }

    // ── backfill time window (AC6.1, AC6.2, AC6.3) ──

    #[tokio::test]
    async fn backfill_filters_by_time_window() {
        let dir = tempfile::tempdir().unwrap();
        let now_ms: i64 = 1_736_937_000_000; // 2025-01-15T10:30:00 UTC
        let lookback_seconds: i64 = 60;

        // File within the window: 30 seconds ago
        create_closed_jfr(
            dir.path(),
            "within.jfr",
            now_ms * 1_000_000 - 30_000_000_000i64,
        );
        // File outside the window: 300 seconds ago
        create_closed_jfr(
            dir.path(),
            "too_old.jfr",
            now_ms * 1_000_000 - 300_000_000_000i64,
        );
        // File with marker: within window but has .uploaded sibling
        create_closed_jfr(
            dir.path(),
            "skipped.jfr",
            now_ms * 1_000_000 - 10_000_000_000i64,
        );
        std::fs::write(dir.path().join("skipped.uploaded"), b"").unwrap();

        let count = Arc::new(AtomicUsize::new(0));
        let uploader = Arc::new(make_count_uploader(count.clone()));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 4);

        scanner.backfill(lookback_seconds, now_ms).await;

        // Only the within-window, unmarked file should be uploaded
        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "only within-window unmarked file should be uploaded"
        );
        assert!(
            dir.path().join("within.uploaded").exists(),
            "within.jfr should have .uploaded marker"
        );
        assert!(
            !dir.path().join("too_old.uploaded").exists(),
            "too_old.jfr should NOT be uploaded"
        );
        assert!(
            dir.path().join("skipped.uploaded").exists(),
            "skipped.jfr should keep its original .uploaded marker"
        );
    }

    #[tokio::test]
    async fn backfill_zero_lookback_only_exact_time() {
        let dir = tempfile::tempdir().unwrap();
        let now_ms: i64 = 1_736_937_000_000;
        let lookback_seconds: i64 = 0;

        // File exactly at reference_time
        create_closed_jfr(dir.path(), "exact.jfr", now_ms * 1_000_000);
        // File 1 second before reference — outside zero-lookback window
        create_closed_jfr(
            dir.path(),
            "one_sec_before.jfr",
            now_ms * 1_000_000 - 1_000_000_000i64,
        );

        let count = Arc::new(AtomicUsize::new(0));
        let uploader = Arc::new(make_count_uploader(count.clone()));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 4);

        scanner.backfill(lookback_seconds, now_ms).await;

        // Zero lookback: cutoff == ref_ns. Window is [ref_ns, ref_ns] — exact match only.
        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "zero lookback should only include files at exactly reference_time"
        );
    }

    #[tokio::test]
    async fn backfill_large_lookback_does_not_panic() {
        let dir = tempfile::tempdir().unwrap();
        let now_ms: i64 = 1_736_937_000_000;

        // Use a lookback that's large but won't overflow when multiplied by NS_PER_SEC.
        // i64::MAX / NS_PER_SEC ≈ 9.2e9 seconds (~292 years). Use a tenth of that to
        // stay well within bounds while still being far larger than any real lookback.
        let large_lookback = i64::MAX / (crate::chunk::NS_PER_SEC * 10);
        let count = Arc::new(AtomicUsize::new(0));
        let uploader = Arc::new(make_count_uploader(count.clone()));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 4);

        // Should not panic even with extreme lookback
        scanner.backfill(large_lookback, now_ms).await;
        // If we get here without panicking, the test passes
    }

    // ── tick uploads new chunks when enabled (AC6.4) ──

    #[tokio::test]
    async fn tick_uploads_new_closed_chunks_when_enabled() {
        let dir = tempfile::tempdir().unwrap();
        let count = Arc::new(AtomicUsize::new(0));

        // Create an unmarked, closed JFR file
        create_closed_jfr(dir.path(), "new.jfr", 1_700_000_000_000_000_000);

        let uploader = Arc::new(make_count_uploader(count.clone()));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 4);

        scanner.tick(true).await;

        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "new chunk should be uploaded when enabled"
        );
        assert!(
            dir.path().join("new.uploaded").exists(),
            "new.jfr should have .uploaded marker"
        );
    }

    #[tokio::test]
    async fn tick_uploads_multiple_chunks_concurrently() {
        let dir = tempfile::tempdir().unwrap();
        let count = Arc::new(AtomicUsize::new(0));

        // Create 5 closed, unmarked JFR files
        for i in 0..5 {
            create_closed_jfr(
                dir.path(),
                &format!("chunk_{i}.jfr"),
                1_700_000_000_000_000_000i64,
            );
        }

        let uploader = Arc::new(make_count_uploader(count.clone()));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 4);

        scanner.tick(true).await;

        assert_eq!(
            count.load(Ordering::SeqCst),
            5,
            "all 5 chunks should be uploaded"
        );
        // All 5 should have .uploaded markers
        for i in 0..5 {
            assert!(
                dir.path().join(format!("chunk_{i}.uploaded")).exists(),
                "chunk_{i}.jfr should have .uploaded marker"
            );
        }
    }

    // ── tick disabled still sweeps markers (AC6.5) ──

    #[tokio::test]
    async fn tick_disabled_still_sweeps_orphan_markers() {
        let dir = tempfile::tempdir().unwrap();
        let count = Arc::new(AtomicUsize::new(0));

        // Create a closed JFR file that would be uploaded if enabled
        create_closed_jfr(dir.path(), "new.jfr", 1_700_000_000_000_000_000);
        // Create orphan markers (no corresponding chunk)
        let orphan = dir.path().join("orphan.uploaded");
        std::fs::write(&orphan, b"").unwrap();
        let orphan_failed = dir.path().join("orphan_failed.failed");
        std::fs::write(&orphan_failed, b"").unwrap();

        let uploader = Arc::new(make_count_uploader(count.clone()));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 4);

        scanner.tick(false).await; // disabled

        // No uploads should happen
        assert_eq!(
            count.load(Ordering::SeqCst),
            0,
            "no uploads when tick is disabled"
        );
        // Orphan markers should still be swept
        assert!(!orphan.exists(), "orphan .uploaded marker should be swept");
        assert!(
            !orphan_failed.exists(),
            "orphan .failed marker should be swept"
        );
    }

    // ── sweep_markers orphan (AC6.6) ──

    #[tokio::test]
    async fn sweep_markers_deletes_orphan_markers() {
        let dir = tempfile::tempdir().unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let uploader = Arc::new(make_count_uploader(count.clone()));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 4);

        // Create orphan markers (no chunk file exists)
        let orphan = dir.path().join("orphan.uploaded");
        std::fs::write(&orphan, b"").unwrap();
        let orphan_failed = dir.path().join("orphan_failed.failed");
        std::fs::write(&orphan_failed, b"").unwrap();

        let markers = vec![orphan.clone(), orphan_failed.clone()];
        scanner.sweep_markers(&markers).await;

        assert!(!orphan.exists(), "orphan .uploaded marker should be deleted");
        assert!(
            !orphan_failed.exists(),
            "orphan .failed marker should be deleted"
        );
    }

    // ── sweep_markers stale .failed (AC6.7) ──

    #[tokio::test]
    async fn sweep_markers_removes_stale_failed_markers() {
        let dir = tempfile::tempdir().unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let uploader = Arc::new(make_count_uploader(count.clone()));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 4);

        // Create a .failed marker with a corresponding chunk (so it's not an orphan)
        let chunk_path = create_closed_jfr(dir.path(), "stale.jfr", 1_700_000_000_000_000_000);
        let failed = dir.path().join("stale.failed");
        std::fs::write(&failed, b"").unwrap();

        // Set mtime to 15 minutes ago (FAILED_RETRY_AFTER_MS = 10 min)
        let f = File::open(&failed).unwrap();
        let fifteen_min_ago = SystemTime::now() - Duration::from_mins(15);
        let times = File::set_times(&f, std::fs::FileTimes::new().set_modified(fifteen_min_ago));
        assert!(times.is_ok(), "should be able to set file modified time");
        drop(f);

        let markers = vec![failed.clone()];
        scanner.sweep_markers(&markers).await;

        assert!(
            !failed.exists(),
            "stale .failed marker should be deleted"
        );
        // The chunk file itself should not be deleted
        assert!(
            chunk_path.exists(),
            "stale.jfr chunk should not be deleted"
        );
    }

    // ── tick skips chunks already marked (AC6.9) ──

    #[tokio::test]
    async fn tick_skips_chunks_already_marked() {
        let dir = tempfile::tempdir().unwrap();
        let count = Arc::new(AtomicUsize::new(0));

        // Create a closed JFR file with its .uploaded marker
        create_closed_jfr(dir.path(), "done.jfr", 1_700_000_000_000_000_000);
        std::fs::write(dir.path().join("done.uploaded"), b"").unwrap();

        let uploader = Arc::new(make_count_uploader(count.clone()));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 4);

        scanner.tick(true).await;

        // Chunk with marker should not be uploaded
        assert_eq!(
            count.load(Ordering::SeqCst),
            0,
            "already-marked chunk should not be uploaded"
        );
    }

    // ── known_marked cache persists across ticks ──

    #[tokio::test]
    async fn known_marked_cache_persists_across_ticks() {
        let dir = tempfile::tempdir().unwrap();
        let count = Arc::new(AtomicUsize::new(0));

        // Create a chunk with its marker
        let chunk_path = create_closed_jfr(dir.path(), "persist.jfr", 1_700_000_000_000_000_000);
        std::fs::write(dir.path().join("persist.uploaded"), b"").unwrap();

        let uploader = Arc::new(make_count_uploader(count.clone()));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 4);

        // First tick: chunk is skipped (has marker), cache is populated
        scanner.tick(true).await;
        assert_eq!(count.load(Ordering::SeqCst), 0);

        // Verify the cache now contains the chunk
        {
            let cache = scanner.known_marked.lock().await;
            assert!(
                cache.contains(&chunk_path),
                "chunk should be in known_marked after first tick"
            );
        }

        // Remove the marker from disk
        std::fs::remove_file(dir.path().join("persist.uploaded")).unwrap();

        // Second tick: without the marker, the chunk should be removed from cache
        // (cache is pruned to only contain marked entries) and then uploaded
        scanner.tick(true).await;

        assert_eq!(
            count.load(Ordering::SeqCst),
            1,
            "chunk should be uploaded after marker is removed"
        );
    }

    // ── constructor precondition: workers > 0 ──

    #[test]
    #[should_panic(expected = "workers must be >= 1")]
    fn scanner_new_zero_workers_panics() {
        let uploader = Arc::new(make_count_uploader(Arc::new(AtomicUsize::new(0))));
        let _scanner = Scanner::new(PathBuf::from("/tmp"), uploader, 0);
    }
}
