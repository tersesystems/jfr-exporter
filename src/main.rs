mod chunk;
mod scanner;
mod toggle;
mod uploader;

#[cfg(test)]
mod emulator_tests;

use anyhow::Result;
use clap::Parser;
use std::sync::Arc;
use std::time::Duration;
use tokio::signal;
use tracing::{info, warn};

use crate::scanner::Scanner;
use crate::toggle::{Toggle, TogglePoller};
use crate::uploader::Uploader;

#[derive(Debug, Parser)]
#[command(name = "jfr-exporter", about = "Upload closed JFR chunks from a local directory to S3")]
struct Args {
    /// JFR repository directory (required)
    #[arg(long)]
    jfr_dir: String,

    /// Toggle JSON file path (required)
    #[arg(long)]
    toggle: String,

    /// Service label for S3 key (required)
    #[arg(long)]
    service: String,

    /// Pod label for S3 key (required)
    #[arg(long)]
    pod: String,

    /// Compress chunks with zstd before upload (produces .jfr.zst keys)
    #[arg(long, default_value_t = false)]
    compress: bool,
}

#[derive(Debug, Clone)]
struct Config {
    s3_bucket: String,
    s3_prefix: String,
    s3_endpoint: Option<String>,
    redact_path: Option<String>,
    max_retries: u32,
    base_delay_ms: f64,
    max_jitter_ms: f64,
    toggle_poll_ms: u64,
    scan_interval_ms: u64,
    upload_threads: usize,
    shutdown_drain_ms: u64,
}

impl Config {
    fn from_env() -> Result<Self> {
        let upload_threads = std::env::var("JFR_EXPORTER_UPLOAD_THREADS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or_else(|| {
                let cpu = std::thread::available_parallelism()
                    .map_or(1, std::num::NonZero::get);
                (cpu * 2).min(8)
            });

        Ok(Self {
            s3_bucket: require_env("JFR_EXPORTER_S3_BUCKET")?,
            s3_prefix: std::env::var("JFR_EXPORTER_S3_PREFIX")
                .unwrap_or_else(|_| "jfr-raw".into()),
            s3_endpoint: std::env::var("JFR_EXPORTER_S3_ENDPOINT").ok(),
            redact_path: std::env::var("JFR_EXPORTER_REDACT_PATH").ok(),
            max_retries: env_parse("JFR_EXPORTER_RETRY_MAX_ATTEMPTS", 3),
            base_delay_ms: env_parse("JFR_EXPORTER_RETRY_BASE_DELAY_MS", 1000.0_f64),
            max_jitter_ms: env_parse("JFR_EXPORTER_RETRY_MAX_JITTER_MS", 30000.0_f64),
            toggle_poll_ms: env_parse("JFR_EXPORTER_TOGGLE_POLL_MS", 30000_u64).max(1),
            scan_interval_ms: env_parse("JFR_EXPORTER_SCAN_INTERVAL_MS", 5000_u64).max(1),
            upload_threads,
            shutdown_drain_ms: env_parse("JFR_EXPORTER_SHUTDOWN_DRAIN_MS", 35000_u64),
        })
    }

    fn log_config(&self) {
        info!(
            s3_bucket = %self.s3_bucket,
            s3_prefix = %self.s3_prefix,
            s3_endpoint = ?self.s3_endpoint,
            redact_enabled = self.redact_path.is_some(),
            max_retries = self.max_retries,
            toggle_poll_ms = self.toggle_poll_ms,
            scan_interval_ms = self.scan_interval_ms,
            upload_threads = self.upload_threads,
            shutdown_drain_ms = self.shutdown_drain_ms,
            "configuration loaded"
        );
    }
}

/// Current time in milliseconds since Unix epoch.
/// Defined here so it can be shared across modules without creating a circular dependency.
pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(0)
}

/// Build an S3 client, applying force_path_style + endpoint when a custom
/// endpoint is configured (e.g. AWS Emulator for local development).
async fn build_s3_client(endpoint: Option<&str>) -> aws_sdk_s3::Client {
    let s3_base = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(
            std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into()),
        ))
        .load()
        .await;
    let mut s3_builder = aws_sdk_s3::config::Builder::from(&s3_base);
    if let Some(ep) = endpoint {
        s3_builder = s3_builder.endpoint_url(ep).force_path_style(true);
    }
    aws_sdk_s3::Client::from_conf(s3_builder.build())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("jfr_exporter=info")),
        )
        .init();

    let args = Args::parse();
    let config = Config::from_env()?;
    config.log_config();

    info!(
        jfr_dir = %args.jfr_dir,
        toggle = %args.toggle,
        service = %args.service,
        pod = %args.pod,
        compress = args.compress,
        upload_threads = config.upload_threads,
        "exporter starting"
    );

    // Build AWS S3 client. force_path_style is required for custom endpoints
    // (the AWS Emulator serves S3 on an IP endpoint, so the bucket must go in
    // the request path).
    let s3_client = build_s3_client(config.s3_endpoint.as_deref()).await;

    // Build uploader
    let uploader = Arc::new(Uploader::new(
        Box::new(s3_client),
        config.s3_bucket.clone(),
        config.s3_prefix.clone(),
        args.service.clone(),
        args.pod.clone(),
        args.compress,
        config.max_retries,
        config.base_delay_ms,
        config.max_jitter_ms,
        config.redact_path.clone(),
    ));

    // Build scanner
    let scanner = Arc::new(Scanner::new(
        args.jfr_dir.clone().into(),
        uploader.clone(),
        config.upload_threads,
    ));

    // Build toggle with backfill callback
    let toggle = Arc::new(Toggle::new({
        let scanner = scanner.clone();
        move |lookback_seconds, now_ms| {
            let scanner = scanner.clone();
            tokio::spawn(async move {
                scanner.backfill(lookback_seconds, now_ms).await;
            });
        }
    }));

    let mut poller = TogglePoller::new(args.toggle.clone(), toggle.clone());

    // Run poll immediately on startup; if backfill was dispatched, skip
    // the first scan tick to avoid racing the spawned backfill task.
    let skip_first_scan = poller.poll().await;
    let mut skip_next_scan = skip_first_scan;

    // Use interval_at so the first tick fires after one period (matching
    // Go's time.Ticker semantics) rather than immediately. Use Skip
    // behavior: if a tick is delayed (e.g. by a long scan) we skip the
    // missed tick instead of firing it instantly as Burst would.
    let mut toggle_ivl = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_millis(config.toggle_poll_ms),
        Duration::from_millis(config.toggle_poll_ms),
    );
    toggle_ivl.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut scan_ivl = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_millis(config.scan_interval_ms),
        Duration::from_millis(config.scan_interval_ms),
    );
    scan_ivl.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    // SIGINT (ctrl_c) via Unix signal, consistent with SIGTERM handling below
    let ctrl_c = {
        let mut s = signal::unix::signal(signal::unix::SignalKind::interrupt())?;
        async move { s.recv().await }
    };
    tokio::pin!(ctrl_c);

    // SIGTERM via Unix signal
    let sigterm = {
        let mut s = signal::unix::signal(signal::unix::SignalKind::terminate())?;
        async move { s.recv().await }
    };
    tokio::pin!(sigterm);

    loop {
        tokio::select! {
            _ = toggle_ivl.tick() => {
                if poller.poll().await {
                    skip_next_scan = true;
                }
            }
            _ = scan_ivl.tick() => {
                if std::mem::take(&mut skip_next_scan) {
                    continue;
                }
                scanner.tick(toggle.is_enabled()).await;
            }
            _ = &mut ctrl_c => {
                info!("received SIGINT — starting drain");
                drain_and_exit(&scanner, &toggle, config.shutdown_drain_ms, config.scan_interval_ms).await;
                return Ok(());
            }
            _ = &mut sigterm => {
                info!("received SIGTERM — starting drain");
                drain_and_exit(&scanner, &toggle, config.shutdown_drain_ms, config.scan_interval_ms).await;
                return Ok(());
            }
        }
    }
}

async fn drain_and_exit(
    scanner: &Scanner,
    toggle: &Toggle,
    shutdown_drain_ms: u64,
    scan_interval_ms: u64,
) {
    if shutdown_drain_ms == 0 {
        info!("shutdown_drain_ms=0 — exiting immediately");
        return;
    }

    if shutdown_drain_ms <= scan_interval_ms {
        warn!(
            shutdown_drain_ms,
            scan_interval_ms,
            "shutdown_drain_ms <= scan_interval_ms: drain may only perform one scan"
        );
    }

    info!(drain_ms = shutdown_drain_ms, "shutting down, draining");

    let deadline = tokio::time::Instant::now() + Duration::from_millis(shutdown_drain_ms);

    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let delay = std::cmp::min(Duration::from_millis(scan_interval_ms), remaining);
        tokio::time::sleep(delay).await;
        scanner.tick(toggle.is_enabled()).await;
    }

    info!("drain complete, exiting");
}

fn require_env(name: &str) -> Result<String> {
    std::env::var(name)
        .map_err(|_| anyhow::anyhow!("required environment variable {name} is not set"))
}

fn env_parse<T: std::str::FromStr>(key: &str, default: T) -> T {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scanner::Scanner;
    use crate::uploader::Uploader;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::path::PathBuf;

    struct TestS3;

    #[async_trait::async_trait]
    impl crate::uploader::S3Putter for TestS3 {
        async fn put_object(
            &self,
            _bucket: &str,
            _key: &str,
            _body: Vec<u8>,
            _service: &str,
            _pod: &str,
        ) -> Result<(), String> {
            Ok(())
        }
    }

    fn make_test_uploader() -> Uploader {
        Uploader::new(
            Box::new(TestS3),
            "bucket".into(),
            "prefix".into(),
            "svc".into(),
            "pod".into(),
            false,
            3,
            1000.0,
            30000.0,
            None,
        )
    }

    // ── drain_and_exit tests ──

    #[tokio::test]
    async fn drain_exits_immediately_when_zero() {
        let scanner = Scanner::new(PathBuf::from("/nonexistent"), Arc::new(make_test_uploader()), 1);
        let toggle = Toggle::new(|_, _| {});

        let start = tokio::time::Instant::now();
        drain_and_exit(&scanner, &toggle, 0, 5000).await;
        let elapsed = start.elapsed();

        assert!(elapsed < Duration::from_millis(100), "elapsed: {elapsed:?}");
    }

    struct CountS3 {
        count: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl crate::uploader::S3Putter for CountS3 {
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

    #[tokio::test]
    async fn drain_performs_at_least_one_scan() {
        let dir = tempfile::tempdir().unwrap();
        let count = Arc::new(AtomicUsize::new(0));

        // Create a minimal closed JFR chunk
        let header_size = crate::chunk::HEADER_MIN_SIZE;
        let mut buf = vec![0u8; usize::try_from(header_size).unwrap()];
        buf[8..16].copy_from_slice(&header_size.to_be_bytes());
        buf[32..40].copy_from_slice(&1_700_000_000_000_000_000i64.to_be_bytes());
        buf[64] = 0x00;
        std::fs::write(dir.path().join("drain.jfr"), &buf).unwrap();

        let uploader = Arc::new(Uploader::new(
            Box::new(CountS3 { count: count.clone() }),
            "bucket".into(),
            "jfr-raw".into(),
            "svc".into(),
            "pod".into(),
            false,
            3,
            1000.0,
            30000.0,
            None,
        ));
        let scanner = Scanner::new(dir.path().to_path_buf(), uploader, 1);
        let toggle = Toggle::new(|_, _| {});
        toggle.enable(300, 0);

        drain_and_exit(&scanner, &toggle, 2000, 100).await;

        assert!(
            count.load(Ordering::SeqCst) >= 1,
            "should have uploaded at least one chunk during drain"
        );
    }

    #[tokio::test]
    async fn drain_respects_deadline() {
        let scanner = Scanner::new(PathBuf::from("/nonexistent"), Arc::new(make_test_uploader()), 1);
        let toggle = Toggle::new(|_, _| {});

        let start = tokio::time::Instant::now();
        // Short drain (500ms) with a scan interval much larger than the deadline.
        // With the bounded-sleep fix, the loop should sleep at most ~500ms and exit.
        drain_and_exit(&scanner, &toggle, 500, 5000).await;
        let elapsed = start.elapsed();

        assert!(
            elapsed < Duration::from_millis(1500),
            "drain exceeded deadline: elapsed={elapsed:?}",
        );
    }

    #[tokio::test]
    async fn drain_terminates_at_or_before_deadline() {
        // With a non-existent JFR dir, tick() returns immediately (walk fails).
        // This stresses the loop's timing: it should exit within deadline + epsilon.
        let scanner = Scanner::new(PathBuf::from("/nonexistent"), Arc::new(make_test_uploader()), 1);
        let toggle = Toggle::new(|_, _| {});

        let drain_ms: u64 = 200;
        let scan_ms: u64 = 20;
        let start = tokio::time::Instant::now();
        drain_and_exit(&scanner, &toggle, drain_ms, scan_ms).await;
        let elapsed_ms: u64 = start.elapsed().as_millis().try_into().unwrap_or(u64::MAX);

        // Should exit no earlier than drain_ms, and no later than drain_ms + generous buffer
        assert!(
            elapsed_ms >= drain_ms,
            "drain should run for at least {drain_ms}ms, got {elapsed_ms}ms"
        );
        assert!(
            elapsed_ms < drain_ms + 500,
            "drain should terminate within {drain_ms}+500ms, got {elapsed_ms}ms"
        );
    }

    // ── env_parse ──

    #[test]
    fn env_parse_returns_default_on_missing() {
        assert_eq!(env_parse("NONEXISTENT_VAR_XYZ", 42u64), 42);
    }

    #[test]
    fn env_parse_returns_parsed_value() {
        let key = "TEST_ENV_PARSE_VAR";
        std::env::set_var(key, "99");
        let result = env_parse(key, 0u64);
        std::env::remove_var(key);
        assert_eq!(result, 99);
    }

    #[test]
    fn env_parse_returns_default_on_invalid() {
        let key = "TEST_ENV_PARSE_INVALID";
        std::env::set_var(key, "not-a-number");
        let result = env_parse(key, 42u64);
        std::env::remove_var(key);
        assert_eq!(result, 42);
    }
}
