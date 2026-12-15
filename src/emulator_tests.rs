//! Integration tests against AWS Emulator (https://github.com/aws/aws-emulator).
//!
//! These exercise the real S3 surface this exporter depends on — PutObject
//! with content-length and metadata, path-style addressing, the marker
//! protocol, and restart-with-partial-state semantics — instead of the
//! in-process `S3Putter` mocks used by the unit tests.
//!
//! They are `#[ignore]`d so plain `cargo test` stays hermetic. Run them with:
//!
//! ```sh
//! dev/run-aws-emulator.sh up
//! source dev/aws-emulator.env
//! cargo test --locked -- --ignored
//! ```
//!
//! The emulator keeps state in memory only and regenerates credentials and
//! its CA certificate on every start; `dev/aws-emulator.env` (written by the
//! script) exports the matching SDK environment, including `AWS_CA_BUNDLE`.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::scanner::Scanner;
use crate::uploader::{S3Putter, Uploader};

fn emulator_endpoint() -> String {
    std::env::var("JFR_EXPORTER_S3_ENDPOINT").expect(
        "JFR_EXPORTER_S3_ENDPOINT is not set — run dev/run-aws-emulator.sh and source dev/aws-emulator.env",
    )
}

fn emulator_bucket() -> String {
    std::env::var("JFR_EXPORTER_S3_BUCKET").expect(
        "JFR_EXPORTER_S3_BUCKET is not set — run dev/run-aws-emulator.sh and source dev/aws-emulator.env",
    )
}

/// Creates the test bucket, ignoring AlreadyExists-style errors. Needed on
/// every emulator start because state is in-memory only.
async fn ensure_bucket(client: &aws_sdk_s3::Client, bucket: &str) {
    let _ = client.create_bucket().bucket(bucket).send().await;
    client
        .head_bucket()
        .bucket(bucket)
        .send()
        .await
        .expect("test bucket should exist after create attempt");
}

/// Writes a minimal closed JFR chunk with the given start timestamp, exactly
/// like the unit-test helpers: state byte 0x00 at offset 64, chunk size equal
/// to the file size at offset 8.
fn write_closed_jfr(dir: &Path, name: &str, start_time_ns: i64) -> std::path::PathBuf {
    let path = dir.join(name);
    let header_size = crate::chunk::HEADER_MIN_SIZE;
    let mut buf = vec![0u8; usize::try_from(header_size).unwrap()];
    buf[8..16].copy_from_slice(&header_size.to_be_bytes());
    buf[32..40].copy_from_slice(&start_time_ns.to_be_bytes());
    buf[64] = 0x00;
    std::fs::write(&path, buf).unwrap();
    path
}

/// Writes a minimal open (in-progress) JFR chunk: state byte 0x01.
fn write_open_jfr(dir: &Path, name: &str) -> std::path::PathBuf {
    let path = dir.join(name);
    let header_size = crate::chunk::HEADER_MIN_SIZE;
    let mut buf = vec![0u8; usize::try_from(header_size).unwrap()];
    buf[8..16].copy_from_slice(&header_size.to_be_bytes());
    buf[64] = 0x01;
    std::fs::write(&path, buf).unwrap();
    path
}

/// Real AWS S3 client wrapped in a put counter, so tests can assert exactly
/// how many uploads ran across ticks and across Scanner restarts. `bucket`
/// must exist on the emulator (call `ensure_bucket` first).
struct CountingS3 {
    inner: aws_sdk_s3::Client,
    puts: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl S3Putter for CountingS3 {
    async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        body: Vec<u8>,
        service: &str,
        pod: &str,
    ) -> Result<(), String> {
        self.puts.fetch_add(1, Ordering::SeqCst);
        S3Putter::put_object(&self.inner, bucket, key, body, service, pod).await
    }
}

fn make_counting_uploader(client: aws_sdk_s3::Client, bucket: String, puts: Arc<AtomicUsize>) -> Uploader {
    Uploader::new(
        Box::new(CountingS3 { inner: client, puts }),
        bucket,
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

// ── S3 surface fidelity ──

#[tokio::test]
#[ignore = "requires AWS Emulator: dev/run-aws-emulator.sh up && source dev/aws-emulator.env"]
async fn put_object_roundtrip_with_metadata_and_content_length() {
    let bucket = emulator_bucket();
    let client = crate::build_s3_client(Some(&emulator_endpoint())).await;
    ensure_bucket(&client, &bucket).await;

    let body: Vec<u8> = (0..64 * 1024u32).map(|i| (i % 251) as u8).collect();

    S3Putter::put_object(&client, &bucket, "roundtrip/test.bin", body.clone(), "svc-a", "pod-1")
        .await
        .expect("PutObject with content-length + metadata should succeed on the emulator");

    let obj = client
        .get_object()
        .bucket(&bucket)
        .key("roundtrip/test.bin")
        .send()
        .await
        .expect("GetObject should find the uploaded object");

    // Read metadata/content-length before consuming the body (partial move).
    let metadata = obj
        .metadata()
        .expect("service/pod metadata should round-trip")
        .clone();
    assert_eq!(metadata.get("service").map(String::as_str), Some("svc-a"));
    assert_eq!(metadata.get("pod").map(String::as_str), Some("pod-1"));
    assert_eq!(obj.content_length(), Some(body.len() as i64));

    let data = obj.body.collect().await.expect("read object body").into_bytes();
    assert_eq!(data.as_ref(), body.as_slice(), "object bytes must round-trip");
}

#[tokio::test]
#[ignore = "requires AWS Emulator: dev/run-aws-emulator.sh up && source dev/aws-emulator.env"]
async fn upload_lands_object_at_expected_key_and_writes_marker() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = emulator_bucket();
    let client = crate::build_s3_client(Some(&emulator_endpoint())).await;
    ensure_bucket(&client, &bucket).await;

    // 2025-01-15T10:30:00Z
    let path = write_closed_jfr(dir.path(), "emul.jfr", 1_736_937_000_000_000_000);
    let uploader = Uploader::new(
        Box::new(client.clone()),
        bucket.clone(),
        "jfr-raw".into(),
        "test-svc".into(),
        "test-pod".into(),
        false,
        3,
        1000.0,
        30000.0,
        None,
    );

    let key = uploader.build_key(&path).await;
    assert!(key.contains("service=test-svc/pod=test-pod"));
    assert!(key.contains("year=2025/month=01/day=15"), "key was: {key}");
    assert!(key.ends_with("/emul.jfr"), "key was: {key}");

    assert!(uploader.upload(&path).await, "upload should succeed");
    assert!(
        dir.path().join("emul.uploaded").exists(),
        "successful upload must write the .uploaded marker"
    );

    // The object must be readable at exactly the key `build_key` produced,
    // with the chunk bytes as its body.
    let expected_body = std::fs::read(&path).unwrap();
    let obj = client
        .get_object()
        .bucket(&bucket)
        .key(&key)
        .send()
        .await
        .expect("uploaded object should be readable at its key");
    let data = obj.body.collect().await.expect("read object body").into_bytes();
    assert_eq!(data.as_ref(), expected_body.as_slice());
}

// ── marker protocol + restart semantics against real S3 ──

#[tokio::test]
#[ignore = "requires AWS Emulator: dev/run-aws-emulator.sh up && source dev/aws-emulator.env"]
async fn scanner_tick_uploads_closed_chunks_then_markers_prevent_reupload() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = emulator_bucket();
    let client = crate::build_s3_client(Some(&emulator_endpoint())).await;
    ensure_bucket(&client, &bucket).await;

    write_closed_jfr(dir.path(), "a.jfr", 1_700_000_000_000_000_000);
    write_closed_jfr(dir.path(), "b.jfr", 1_700_000_000_000_000_001);
    write_open_jfr(dir.path(), "open.jfr");
    let puts = Arc::new(AtomicUsize::new(0));

    // First tick uploads the two closed chunks, skips the open one.
    let scanner = Scanner::new(
        dir.path().to_path_buf(),
        Arc::new(make_counting_uploader(client.clone(), bucket.clone(), puts.clone())),
        2,
    );
    scanner.tick(true).await;
    assert_eq!(puts.load(Ordering::SeqCst), 2, "both closed chunks upload on first tick");
    assert!(dir.path().join("a.uploaded").exists());
    assert!(dir.path().join("b.uploaded").exists());
    assert!(!dir.path().join("open.uploaded").exists(), "open chunk must not upload");

    // Second tick: markers on disk prevent any re-upload.
    scanner.tick(true).await;
    assert_eq!(puts.load(Ordering::SeqCst), 2, "marked chunks must not re-upload");

    // Restart semantics: a fresh Scanner (empty in-memory cache) still honors
    // on-disk markers — the crash-recovery contract.
    let restarted = Scanner::new(
        dir.path().to_path_buf(),
        Arc::new(make_counting_uploader(client, bucket, puts.clone())),
        2,
    );
    restarted.tick(true).await;
    assert_eq!(
        puts.load(Ordering::SeqCst),
        2,
        "a restarted exporter must not re-upload chunks that already have markers"
    );
}

#[tokio::test]
#[ignore = "requires AWS Emulator: dev/run-aws-emulator.sh up && source dev/aws-emulator.env"]
async fn stale_failed_marker_is_swept_then_chunk_is_retried() {
    let dir = tempfile::tempdir().unwrap();
    let bucket = emulator_bucket();
    let client = crate::build_s3_client(Some(&emulator_endpoint())).await;
    ensure_bucket(&client, &bucket).await;

    write_closed_jfr(dir.path(), "stale.jfr", 1_700_000_000_000_000_000);
    let failed = dir.path().join("stale.failed");
    std::fs::write(&failed, b"").unwrap();

    // Age the marker past FAILED_RETRY_AFTER_MS (10 min) so the sweep clears it.
    let f = std::fs::File::open(&failed).unwrap();
    let fifteen_min_ago = std::time::SystemTime::now() - std::time::Duration::from_secs(900);
    let set = f.set_times(std::fs::FileTimes::new().set_modified(fifteen_min_ago));
    assert!(set.is_ok(), "should be able to set marker mtime");
    drop(f);

    let puts = Arc::new(AtomicUsize::new(0));
    let scanner = Scanner::new(
        dir.path().to_path_buf(),
        Arc::new(make_counting_uploader(client, bucket, puts.clone())),
        2,
    );

    // First tick sweeps the stale marker; the chunk itself is skipped this
    // tick because the marker existed when the walk built the marked set.
    scanner.tick(true).await;
    assert!(!failed.exists(), "stale .failed marker should be swept");
    assert_eq!(puts.load(Ordering::SeqCst), 0);

    // Next tick sees no marker and uploads the chunk.
    scanner.tick(true).await;
    assert_eq!(puts.load(Ordering::SeqCst), 1, "chunk uploads after its .failed marker was swept");
    assert!(dir.path().join("stale.uploaded").exists());
}
