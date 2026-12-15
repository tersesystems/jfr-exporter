//! Upload pipeline -- port of `exporter/uploader.go`.
//!
//! Handles key construction, optional redaction (shell-out to `jfr-redact`),
//! optional zstd compression, S3 `PutObject` with exponential-backoff retry,
//! and marker file writes.
use anyhow::{Context, Result};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::Client as S3Client;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tracing::{info, warn};

use crate::chunk;

/// Trait abstracting the S3 `PutObject` call -- allows mock injection in tests.
/// `service` and `pod` are passed for metadata but may be ignored by mocks.
#[async_trait::async_trait]
pub trait S3Putter: Send + Sync {
    /// Upload `body` as `bucket`/`key` with metadata labels `service`, `pod`.
    async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        body: Vec<u8>,
        service: &str,
        pod: &str,
    ) -> Result<(), String>;
}

#[async_trait::async_trait]
impl S3Putter for S3Client {
    async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        body: Vec<u8>,
        service: &str,
        pod: &str,
    ) -> Result<(), String> {
        let len = i64::try_from(body.len()).unwrap();
        self.put_object()
            .bucket(bucket.to_string())
            .key(key.to_string())
            .body(ByteStream::from(body))
            .content_length(len)
            .metadata("service", service.to_string())
            .metadata("pod", pod.to_string())
            .send()
            .await
            .map(|_| ())
            .map_err(|e| format!("{e}"))
    }
}

/// Upload pipeline orchestrator.
///
/// Constructs S3 keys, optionally redacts and compresses chunks, uploads
/// with retry, and writes marker files (`.uploaded` or `.failed`).
pub struct Uploader {
    s3: Box<dyn S3Putter>,
    bucket: String,
    prefix: String,
    service: String,
    pod: String,
    compress: bool,
    max_retries: u32,
    base_delay_ms: f64,
    max_jitter_ms: f64,
    redact_path: Option<String>,
}

impl Uploader {
    /// Create a new uploader.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        s3: Box<dyn S3Putter>,
        bucket: String,
        prefix: String,
        service: String,
        pod: String,
        compress: bool,
        max_retries: u32,
        base_delay_ms: f64,
        max_jitter_ms: f64,
        redact_path: Option<String>,
    ) -> Self {
        assert!(max_retries >= 1, "max_retries must be >= 1 (got {max_retries})");
        Self {
            s3,
            bucket,
            prefix,
            service,
            pod,
            compress,
            max_retries,
            base_delay_ms,
            max_jitter_ms,
            redact_path,
        }
    }

    /// Constructs the S3 object key from the chunk's embedded start timestamp.
    /// Falls back to current UTC time on read failure.
    /// Offloads the header read to a blocking thread so it never stalls the runtime.
    pub async fn build_key(&self, path: &Path) -> String {
        use time::OffsetDateTime;

        let p = path.to_path_buf();
        let t = match tokio::task::spawn_blocking(move || chunk::start_time_ns(&p)).await {
            Ok(Ok(ns)) => {
                let secs = ns / chunk::NS_PER_SEC;
                let nanos = u32::try_from((ns % chunk::NS_PER_SEC).unsigned_abs()).unwrap();
                OffsetDateTime::from_unix_timestamp(secs)
                    .unwrap_or_else(|_| OffsetDateTime::now_utc())
                    .replace_nanosecond(nanos)
                    .unwrap_or_else(|_| OffsetDateTime::now_utc())
            }
            Ok(Err(e)) => {
                warn!(path = %path.display(), error = %e, "cannot read start time, using now");
                OffsetDateTime::now_utc()
            }
            Err(join_err) => {
                warn!(path = %path.display(), error = %join_err, "start_time_ns panicked, using now");
                OffsetDateTime::now_utc()
            }
        };

        let suffix = if self.compress { ".jfr.zst" } else { ".jfr" };
        format!(
            "{prefix}/service={service}/pod={pod}/year={year:04}/month={month:02}/day={day:02}/{stem}{suffix}",
            prefix = self.prefix,
            service = self.service,
            pod = self.pod,
            year = t.year(),
            month = u8::from(t.month()),
            day = t.day(),
            stem = chunk::stem_of(path),
        )
    }

    /// Shells out to `jfr-redact` to redact `src`, writing output to a temp file.
    /// Returns the temp file path on success. Caller must delete the temp file.
    async fn redact(&self, src: &Path) -> Result<PathBuf> {
        let tmp = tempfile::NamedTempFile::new()
            .context("cannot create temp file for redaction")?;
        let (_, tmp_path) = tmp
            .keep()
            .context("cannot persist temp file for redaction")?;

        let output = tokio::process::Command::new(self.redact_path.as_ref().unwrap())
            .args([
                "redact",
                &src.display().to_string(),
                &tmp_path.display().to_string(),
                "--config",
                "strict",
            ])
            .output()
            .await
            .context("jfr-redact failed")?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            anyhow::bail!("jfr-redact failed: {stderr}");
        }

        Ok(tmp_path)
    }

    /// Orchestrates the upload of one closed JFR chunk:
    /// optional redact, read, optional compress, `upload_to_s3`, marker write.
    /// Returns `true` on success, `false` on failure (marker written).
    pub async fn upload(&self, path: &Path) -> bool {
        let key = self.build_key(path).await;
        let stem = chunk::stem_of(path);
        let dir = path.parent().unwrap_or(Path::new("."));
        info!(key = %key, "upload");

        let upload_path: PathBuf;
        let redacted_temp;

        if self.redact_path.is_some() {
            match self.redact(path).await {
                Ok(tmp) => {
                    redacted_temp = tmp;
                    upload_path = redacted_temp.clone();
                }
                Err(e) => {
                    warn!(path = %path.display(), error = %e, "redaction failed");
                    let _ = tokio::fs::write(dir.join(format!("{stem}.failed")), []).await;
                    return false;
                }
            }
        } else {
            upload_path = path.to_path_buf();
        }

        // Offload the full chunk read to a blocking thread so we never
        // stall a tokio worker for the duration of the I/O.
        let upload_path_read = upload_path.clone();
        let raw = match tokio::task::spawn_blocking(move || std::fs::read(&upload_path_read))
            .await
        {
            Ok(Ok(d)) => d,
            Ok(Err(e)) => {
                warn!(path = %path.display(), error = %e, "cannot read chunk");
                let _ = tokio::fs::write(dir.join(format!("{stem}.failed")), []).await;
                return false;
            }
            Err(join_err) => {
                warn!(path = %path.display(), error = %join_err, "chunk read panicked");
                let _ = tokio::fs::write(dir.join(format!("{stem}.failed")), []).await;
                return false;
            }
        };

        // zstd compression is CPU-bound — also offload to a blocking thread.
        let body = if self.compress {
            match tokio::task::spawn_blocking(move || zstd::encode_all(raw.as_slice(), 3)).await {
                Ok(Ok(compressed)) => compressed,
                Ok(Err(e)) => {
                    warn!(path = %path.display(), error = %e, "compression failed");
                    let _ = tokio::fs::write(dir.join(format!("{stem}.failed")), []).await;
                    return false;
                }
                Err(join_err) => {
                    warn!(path = %path.display(), error = %join_err, "compression panicked");
                    let _ = tokio::fs::write(dir.join(format!("{stem}.failed")), []).await;
                    return false;
                }
            }
        } else {
            raw
        };

        match self.upload_to_s3(&key, body).await {
            Ok(()) => {
                let _ = tokio::fs::write(dir.join(format!("{stem}.uploaded")), []).await;
                info!(
                    file = %path.file_name().unwrap_or_default().to_string_lossy(),
                    bucket = %self.bucket,
                    key = %key,
                    "uploaded"
                );
                true
            }
            Err(e) => {
                warn!(path = %path.display(), error = %e, "upload failed");
                let _ = tokio::fs::write(dir.join(format!("{stem}.failed")), []).await;
                false
            }
        }
    }

    /// Uploads to S3 with exponential backoff plus random jitter.
    pub async fn upload_to_s3(&self, key: &str, body: Vec<u8>) -> Result<()> {
        use rand::{Rng, SeedableRng};

        // Use StdRng (Send) instead of thread_rng (not Send) so Uploader futures
        // can cross .await points inside tokio::spawn (required by backfill).
        let mut rng = rand::rngs::StdRng::from_entropy();
        let mut last_err = String::new();

        for attempt in 0..self.max_retries {
            match self
                .s3
                .put_object(&self.bucket, key, body.clone(), &self.service, &self.pod)
                .await
            {
                Ok(()) => return Ok(()),
                Err(e) => {
                    last_err = e;
                    let cap = self
                        .max_jitter_ms
                        .min(self.base_delay_ms * 2.0_f64.powi(i32::try_from(attempt).unwrap()));
                    let delay_ms = rng.gen_range(0.0..cap);
                    warn!(
                        attempt = attempt + 1,
                        max = self.max_retries,
                        key,
                        error = %last_err,
                        retry_in_ms = ?delay_ms,
                        "S3 upload attempt failed"
                    );
                    if attempt < self.max_retries - 1 {
                        tokio::time::sleep(Duration::from_secs_f64(delay_ms / 1000.0)).await;
                    }
                }
            }
        }

        anyhow::bail!(
            "S3 upload exhausted {} attempts for key: {key}: {last_err}",
            self.max_retries,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk;
    use std::sync::Mutex;

    /// Creates a minimal JFR header with the given start_time_ns.
    fn write_jfr_with_timestamp(path: &Path, timestamp_ns: i64) {
        let min_size: usize = chunk::HEADER_MIN_SIZE.try_into().unwrap();
        let start_off: usize = chunk::START_TIME_OFFSET.try_into().unwrap();
        let chunk_off: usize = chunk::CHUNK_SIZE_OFFSET.try_into().unwrap();
        let mut buf = vec![0u8; min_size];
        buf[start_off..start_off + 8]
            .copy_from_slice(&timestamp_ns.to_be_bytes());
        buf[chunk_off..chunk_off + 8]
            .copy_from_slice(&chunk::HEADER_MIN_SIZE.to_be_bytes());
        std::fs::write(path, &buf).unwrap();
    }

    struct MockS3 {
        results: Mutex<Vec<Result<(), String>>>,
        captured_body: Mutex<Vec<Vec<u8>>>,
    }

    impl MockS3 {
        fn new(results: Vec<Result<(), String>>) -> Self {
            Self {
                results: Mutex::new(results),
                captured_body: Mutex::new(vec![]),
            }
        }
    }

    #[async_trait::async_trait]
    impl S3Putter for MockS3 {
        async fn put_object(
            &self,
            _bucket: &str,
            _key: &str,
            body: Vec<u8>,
            _service: &str,
            _pod: &str,
        ) -> Result<(), String> {
            self.captured_body.lock().unwrap().push(body);
            self.results.lock().unwrap().pop().unwrap_or(Ok(()))
        }
    }

    fn make_uploader(mock: MockS3, compress: bool) -> Uploader {
        Uploader::new(
            Box::new(mock),
            "test-bucket".into(),
            "jfr-raw".into(),
            "test-svc".into(),
            "test-pod".into(),
            compress,
            3,
            1000.0,
            30000.0,
            None,
        )
    }

    // ---- build_key ----

    #[tokio::test]
    async fn build_key_uses_embedded_timestamp() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chunk.jfr");
        // 2025-01-15T10:30:00 UTC in nanoseconds
        let ts_ns: i64 = 1_736_937_000_000_000_000;
        write_jfr_with_timestamp(&path, ts_ns);
        let u = make_uploader(MockS3::new(vec![]), false);
        let key = u.build_key(&path).await;
        assert!(key.contains("year=2025/month=01/day=15"));
        assert!(key.ends_with("/chunk.jfr"));
        assert!(key.starts_with("jfr-raw/service=test-svc/pod=test-pod/"));
    }

    #[tokio::test]
    async fn build_key_compress_adds_zst_suffix() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("chunk.jfr");
        write_jfr_with_timestamp(&path, 1_736_937_000_000_000_000);
        let u = make_uploader(MockS3::new(vec![]), true);
        let key = u.build_key(&path).await;
        assert!(key.ends_with("/chunk.jfr.zst"));
    }

    #[tokio::test]
    async fn build_key_fallback_on_bad_timestamp() {
        // File doesn't exist -- start_time_ns will fail
        let path = Path::new("/nonexistent/chunk.jfr");
        let u = make_uploader(MockS3::new(vec![]), false);
        let key = u.build_key(path).await;
        // Should still produce a valid key with current date
        assert!(key.starts_with("jfr-raw/service=test-svc/pod=test-pod/"));
        assert!(key.ends_with("/chunk.jfr"));
    }

    // ---- upload_to_s3 ----

    #[tokio::test]
    async fn upload_to_s3_succeeds_first_try() {
        let mock = MockS3::new(vec![Ok(())]);
        let u = make_uploader(mock, false);
        assert!(u.upload_to_s3("test/key", b"data".to_vec()).await.is_ok());
    }

    #[tokio::test]
    async fn upload_to_s3_retries_then_fails() {
        let mock = MockS3::new(vec![
            Err("fail3".into()),
            Err("fail2".into()),
            Err("fail1".into()),
        ]);
        let u = make_uploader(mock, false);
        let err = u.upload_to_s3("test/key", b"data".to_vec()).await.unwrap_err();
        let err_msg = format!("{err}");
        assert!(
            err_msg.contains("exhausted 3 attempts"),
            "expected 'exhausted 3 attempts', got: {err_msg}",
        );
    }

    // ---- upload (marker tests) ----

    #[tokio::test]
    async fn upload_success_writes_uploaded_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.jfr");
        write_jfr_with_timestamp(&path, 1_736_937_000_000_000_000);
        let mock = MockS3::new(vec![Ok(())]);
        let u = make_uploader(mock, false);
        assert!(u.upload(&path).await);
        assert!(dir.path().join("test.uploaded").exists());
    }

    #[tokio::test]
    async fn upload_failure_writes_failed_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.jfr");
        write_jfr_with_timestamp(&path, 1_736_937_000_000_000_000);
        let mock = MockS3::new(vec![Err("fail".into()), Err("fail".into()), Err("fail".into())]);
        let u = make_uploader(mock, false);
        assert!(!u.upload(&path).await);
        assert!(dir.path().join("test.failed").exists());
    }

    // ── marker exclusivity: exactly one of .uploaded or .failed, never both ──

    #[tokio::test]
    async fn upload_success_only_writes_uploaded_not_failed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.jfr");
        write_jfr_with_timestamp(&path, 1_736_937_000_000_000_000);
        let mock = MockS3::new(vec![Ok(())]);
        let u = make_uploader(mock, false);
        assert!(u.upload(&path).await);
        assert!(dir.path().join("test.uploaded").exists());
        assert!(
            !dir.path().join("test.failed").exists(),
            ".failed marker must NOT exist on success"
        );
    }

    #[tokio::test]
    async fn upload_failure_only_writes_failed_not_uploaded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.jfr");
        write_jfr_with_timestamp(&path, 1_736_937_000_000_000_000);
        let mock = MockS3::new(vec![Err("fail".into()), Err("fail".into()), Err("fail".into())]);
        let u = make_uploader(mock, false);
        assert!(!u.upload(&path).await);
        assert!(dir.path().join("test.failed").exists());
        assert!(
            !dir.path().join("test.uploaded").exists(),
            ".uploaded marker must NOT exist on failure"
        );
    }

    // ---- upload with compression ----

    #[tokio::test]
    async fn upload_with_compression_writes_uploaded_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.jfr");
        write_jfr_with_timestamp(&path, 1_736_937_000_000_000_000);
        let mock = MockS3::new(vec![Ok(())]);
        let u = make_uploader(mock, true);
        assert!(u.upload(&path).await);
        assert!(dir.path().join("test.uploaded").exists());
    }

    // ---- read-failure marker ----

    #[tokio::test]
    async fn upload_read_failure_writes_failed_marker() {
        let dir = tempfile::tempdir().unwrap();
        // Path to a nonexistent file -- std::fs::read will fail
        let path = dir.path().join("nonexistent.jfr");
        let mock = MockS3::new(vec![Ok(())]);
        let u = make_uploader(mock, false);
        assert!(!u.upload(&path).await);
        assert!(dir.path().join("nonexistent.failed").exists());
    }

    // ---- redaction failure (AC5.7) ----

    #[tokio::test]
    async fn upload_redact_failure_writes_failed_marker() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.jfr");
        write_jfr_with_timestamp(&path, 1_736_937_000_000_000_000);
        let mock = MockS3::new(vec![Ok(())]);
        let u = Uploader::new(
            Box::new(mock),
            "test-bucket".into(),
            "jfr-raw".into(),
            "test-svc".into(),
            "test-pod".into(),
            false,
            3,
            1000.0,
            30000.0,
            Some("/nonexistent/jfr-redact".into()),
        );
        assert!(!u.upload(&path).await);
        assert!(dir.path().join("test.failed").exists());
    }

    // ── constructor precondition: max_retries >= 1 ──

    #[test]
    #[should_panic(expected = "max_retries must be >= 1")]
    fn new_zero_retries_panics() {
        let mock = MockS3::new(vec![Ok(())]);
        Uploader::new(
            Box::new(mock),
            "bucket".into(),
            "prefix".into(),
            "svc".into(),
            "pod".into(),
            false,
            0, // invalid
            1000.0,
            30000.0,
            None,
        );
    }

    // ── single attempt: max_retries=1 makes exactly one S3 call ──

    #[tokio::test]
    async fn upload_to_s3_single_attempt_no_retry_loop() {
        // max_retries=1: one failure = exhaustion (no retry sleep)
        let mock = MockS3::new(vec![Err("fail".into())]);
        let u = Uploader::new(
            Box::new(mock),
            "bucket".into(),
            "prefix".into(),
            "svc".into(),
            "pod".into(),
            false,
            1,
            1000.0,
            30000.0,
            None,
        );
        let err = u
            .upload_to_s3("test/key", b"data".to_vec())
            .await
            .unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("exhausted 1 attempts"),
            "expected 'exhausted 1 attempts', got: {msg}",
        );
    }

    // ── retry count: N failures = N attempts ──

    #[tokio::test]
    async fn upload_to_s3_exhausts_exact_max_retries() {
        // max_retries=5, 5 failures = message says "exhausted 5 attempts"
        let failures: Vec<Result<(), String>> = (0..5).map(|i| Err(format!("fail{i}"))).collect();
        let mock = MockS3::new(failures);
        let u = Uploader::new(
            Box::new(mock),
            "bucket".into(),
            "prefix".into(),
            "svc".into(),
            "pod".into(),
            false,
            5,
            1000.0,
            30000.0,
            None,
        );
        let err = u
            .upload_to_s3("test/key", b"data".to_vec())
            .await
            .unwrap_err();
        let msg = format!("{err}");
        assert!(
            msg.contains("exhausted 5 attempts"),
            "expected 'exhausted 5 attempts', got: {msg}",
        );
    }
}
