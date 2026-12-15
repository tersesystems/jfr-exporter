//! Toggle file polling and state machine — port of exporter/toggle.go and toggle_poller.go.
//!
//! `Toggle` holds an atomic enabled flag and fires a callback on OFF→ON.
//! `TogglePoller` reads a JSON toggle file and drives state transitions.
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tracing::{info, warn};

/// Keeps `lookback_seconds * NS_PER_SEC` (see `Scanner::backfill`) within i64.
const MAX_LOOKBACK_SECONDS: i64 = i64::MAX / 1_000_000_000;
/// Keeps `duration_seconds * 1_000` (see `TogglePoller::poll`) within i64.
const MAX_DURATION_SECONDS: i64 = i64::MAX / 1_000;

/// Deserialized from toggle.json. Missing/invalid fields are caught in `read_toggle`.
#[derive(Debug, Clone, Deserialize)]
pub struct ToggleConfig {
    pub jfr_enabled: bool,
    pub lookback_seconds: i64,
    #[serde(default)]
    pub duration_seconds: Option<i64>,
}

/// Holds enabled/disabled state and fires a callback on the OFF→ON transition.
/// `is_enabled` is safe to call from any task.
pub struct Toggle {
    enabled: AtomicBool,
    on_enable: Box<dyn Fn(i64, i64) + Send + Sync>,
}

impl Toggle {
    pub fn new(on_enable: impl Fn(i64, i64) + Send + Sync + 'static) -> Self {
        Self {
            enabled: AtomicBool::new(false),
            on_enable: Box::new(on_enable),
        }
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    pub fn enable(&self, lookback_seconds: i64, now_ms: i64) {
        self.enabled.store(true, Ordering::Release);
        (self.on_enable)(lookback_seconds, now_ms);
    }

    pub fn disable(&self) {
        self.enabled.store(false, Ordering::Release);
    }
}

/// Reads and parses toggle.json. Returns `None` for absent file, invalid JSON,
/// or missing required fields.
pub fn read_toggle(path: &Path) -> Option<ToggleConfig> {
    let data = match std::fs::read_to_string(path) {
        Ok(d) => d,
        Err(e) => {
            if e.kind() != std::io::ErrorKind::NotFound {
                warn!(path = %path.display(), error = %e, "toggle file unreadable");
            }
            return None;
        }
    };

    let raw: serde_json::Value = match serde_json::from_str(&data) {
        Ok(v) => v,
        Err(e) => {
            warn!(path = %path.display(), error = %e, "toggle file invalid JSON");
            return None;
        }
    };

    let Some(obj) = raw.as_object() else {
        warn!(path = %path.display(), "toggle file is not a JSON object");
        return None;
    };

    // Warn about unknown fields to catch typos in toggle configuration.
    let known_keys = ["jfr_enabled", "lookback_seconds", "duration_seconds"];
    for key in obj.keys() {
        if !known_keys.contains(&key.as_str()) {
            warn!(path = %path.display(), unknown_field = %key, "toggle config contains unknown field");
        }
    }

    let cfg = match serde_json::from_value::<ToggleConfig>(raw) {
        Ok(cfg) => cfg,
        Err(e) => {
            warn!(path = %path.display(), error = %e, "toggle config malformed");
            return None;
        }
    };

    // Reject out-of-range values that would overflow downstream arithmetic
    // (the scanner multiplies lookback_seconds by NS_PER_SEC; TogglePoller
    // multiplies duration_seconds by 1_000). Treated as malformed, matching
    // the absent/malformed -> off contract.
    if !(0..=MAX_LOOKBACK_SECONDS).contains(&cfg.lookback_seconds) {
        warn!(
            path = %path.display(),
            lookback_seconds = cfg.lookback_seconds,
            "toggle lookback_seconds out of range"
        );
        return None;
    }
    if let Some(d) = cfg.duration_seconds {
        if !(0..=MAX_DURATION_SECONDS).contains(&d) {
            warn!(
                path = %path.display(),
                duration_seconds = d,
                "toggle duration_seconds out of range"
            );
            return None;
        }
    }

    Some(cfg)
}

/// Reads a toggle JSON file and drives `Toggle` state transitions.
/// `poll` must be called from a single task.
pub struct TogglePoller {
    toggle_file: String,
    toggle: Arc<Toggle>,
    session_start_ms: i64,
    duration_expired: bool,
}

impl TogglePoller {
    pub fn new(toggle_file: String, toggle: Arc<Toggle>) -> Self {
        Self {
            toggle_file,
            toggle,
            session_start_ms: 0,
            duration_expired: false,
        }
    }

    /// Reads the toggle file and drives state transitions.
    /// Returns early if the toggle file is absent, malformed, or missing required fields.
    ///
    /// Returns `true` if backfill was just dispatched (OFF→ON transition), enabling
    /// the caller to coordinate startup and avoid racing the first scan tick.
    ///
    /// Note: The Go implementation wraps Poll() in `defer recover()` to catch panics.
    /// Rust does not unwind by default (panics abort), so the recover guard is
    /// intentionally omitted. If future work adds `catch_unwind` to the outer loop,
    /// it should be added in main.rs's call site, not here.
    pub async fn poll(&mut self) -> bool {
        let now_ms = crate::now_ms();
        let toggle_path = PathBuf::from(&self.toggle_file);
        let cfg = tokio::task::spawn_blocking(move || read_toggle(&toggle_path))
            .await
            .unwrap_or(None);

        let Some(cfg) = cfg else {
            if self.toggle.is_enabled() {
                warn!("toggle config absent/malformed — stopping exporter");
                self.toggle.disable();
                self.session_start_ms = 0;
            }
            self.duration_expired = false;
            return false;
        };

        // Auto-stop when duration_seconds elapses.
        if let Some(duration_seconds) = cfg.duration_seconds {
            if self.toggle.is_enabled() && self.session_start_ms != 0 {
                let duration_ms = duration_seconds * 1_000;
                if now_ms - self.session_start_ms >= duration_ms {
                    info!(
                        duration_seconds,
                        elapsed_s = (now_ms - self.session_start_ms) / 1000,
                        "duration_seconds reached — stopping"
                    );
                    self.toggle.disable();
                    self.session_start_ms = 0;
                    self.duration_expired = true;
                }
            }
        }

        if cfg.jfr_enabled && !self.toggle.is_enabled() && !self.duration_expired {
            info!(lookback_seconds = cfg.lookback_seconds, "toggle ON — backfilling");
            self.session_start_ms = now_ms;
            self.toggle.enable(cfg.lookback_seconds, now_ms);
            return true;
        } else if !cfg.jfr_enabled && self.toggle.is_enabled() {
            info!("toggle OFF — stopping exporter");
            self.toggle.disable();
            self.session_start_ms = 0;
            self.duration_expired = false;
        } else if !cfg.jfr_enabled {
            self.duration_expired = false;
        }

        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn write_toggle(path: &Path, content: &str) {
        std::fs::write(path, content).unwrap();
    }

    // ── read_toggle ──

    #[test]
    fn read_toggle_valid() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(&path, r#"{"jfr_enabled": true, "lookback_seconds": 300}"#);
        let cfg = read_toggle(&path).unwrap();
        assert!(cfg.jfr_enabled);
        assert_eq!(cfg.lookback_seconds, 300);
        assert!(cfg.duration_seconds.is_none());
    }

    #[test]
    fn read_toggle_with_duration() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(&path, r#"{"jfr_enabled": true, "lookback_seconds": 300, "duration_seconds": 600}"#);
        let cfg = read_toggle(&path).unwrap();
        assert_eq!(cfg.duration_seconds, Some(600));
    }

    #[test]
    fn read_toggle_absent_file() {
        assert!(read_toggle(Path::new("/nonexistent/toggle.json")).is_none());
    }

    #[test]
    fn read_toggle_invalid_json() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(&path, "not json");
        assert!(read_toggle(&path).is_none());
    }

    #[test]
    fn read_toggle_missing_enabled() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(&path, r#"{"lookback_seconds": 300}"#);
        assert!(read_toggle(&path).is_none());
    }

    #[test]
    fn read_toggle_missing_lookback() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(&path, r#"{"jfr_enabled": true}"#);
        assert!(read_toggle(&path).is_none());
    }

    #[test]
    fn read_toggle_jfr_enabled_is_string() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(&path, r#"{"jfr_enabled": "true", "lookback_seconds": 300}"#);
        assert!(read_toggle(&path).is_none());
    }

    #[test]
    fn read_toggle_jfr_enabled_false() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(&path, r#"{"jfr_enabled": false, "lookback_seconds": 300}"#);
        let cfg = read_toggle(&path).unwrap();
        assert!(!cfg.jfr_enabled);
    }

    // ── read_toggle range validation ──

    #[test]
    fn read_toggle_negative_lookback_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(&path, r#"{"jfr_enabled": true, "lookback_seconds": -1}"#);
        assert!(read_toggle(&path).is_none());
    }

    #[test]
    fn read_toggle_lookback_above_overflow_bound_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        let too_big = MAX_LOOKBACK_SECONDS + 1;
        write_toggle(
            &path,
            &format!(r#"{{"jfr_enabled": true, "lookback_seconds": {too_big}}}"#),
        );
        assert!(read_toggle(&path).is_none());
    }

    #[test]
    fn read_toggle_lookback_at_overflow_bound_accepted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(
            &path,
            &format!(r#"{{"jfr_enabled": true, "lookback_seconds": {MAX_LOOKBACK_SECONDS}}}"#),
        );
        let cfg = read_toggle(&path).unwrap();
        assert_eq!(cfg.lookback_seconds, MAX_LOOKBACK_SECONDS);
    }

    #[test]
    fn read_toggle_negative_duration_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(
            &path,
            r#"{"jfr_enabled": true, "lookback_seconds": 300, "duration_seconds": -5}"#,
        );
        assert!(read_toggle(&path).is_none());
    }

    // ── Toggle ──

    #[test]
    fn toggle_initial_state_disabled() {
        let t = Toggle::new(|_, _| {});
        assert!(!t.is_enabled());
    }

    #[test]
    fn toggle_enable_sets_enabled_and_fires_callback() {
        let called = Arc::new(Mutex::new(Vec::new()));
        let t = Toggle::new({
            let called = Arc::clone(&called);
            move |lookback, now| {
                called.lock().unwrap().push((lookback, now));
            }
        });
        t.enable(300, 1_000_000);
        assert!(t.is_enabled());
        let calls = called.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0], (300, 1_000_000));
    }

    #[test]
    fn toggle_disable_sets_disabled() {
        let t = Toggle::new(|_, _| {});
        t.enable(300, 0);
        assert!(t.is_enabled());
        t.disable();
        assert!(!t.is_enabled());
    }

    #[test]
    fn toggle_enable_twice_fires_callback_twice() {
        let called = Arc::new(Mutex::new(0u32));
        let t = Toggle::new({
            let called = Arc::clone(&called);
            move |_, _| {
                *called.lock().unwrap() += 1;
            }
        });
        t.enable(300, 0);
        t.enable(300, 0);
        assert_eq!(*called.lock().unwrap(), 2);
    }

    // ── TogglePoller ──

    #[tokio::test]
    async fn poller_off_to_on_fires_backfill() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(&path, r#"{"jfr_enabled": true, "lookback_seconds": 300}"#);

        let backfill_called = Arc::new(Mutex::new(false));
        let toggle = Arc::new(Toggle::new({
            let called = Arc::clone(&backfill_called);
            move |_, _| {
                *called.lock().unwrap() = true;
            }
        }));
        let mut poller = TogglePoller::new(path.to_str().unwrap().to_string(), toggle.clone());
        assert!(poller.poll().await);
        assert!(toggle.is_enabled());
        assert!(*backfill_called.lock().unwrap());
    }

    #[tokio::test]
    async fn poller_on_to_off_disables() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");

        write_toggle(&path, r#"{"jfr_enabled": true, "lookback_seconds": 300}"#);
        let toggle = Arc::new(Toggle::new(|_, _| {}));
        let mut poller = TogglePoller::new(path.to_str().unwrap().to_string(), toggle.clone());
        poller.poll().await;
        assert!(toggle.is_enabled());

        write_toggle(&path, r#"{"jfr_enabled": false, "lookback_seconds": 300}"#);
        poller.poll().await;
        assert!(!toggle.is_enabled());
    }

    #[tokio::test]
    async fn poller_absent_file_disables() {
        let toggle = Arc::new(Toggle::new(|_, _| {}));
        toggle.enable(300, 0);
        let mut poller = TogglePoller::new("/nonexistent/toggle.json".to_string(), toggle.clone());
        poller.poll().await;
        assert!(!toggle.is_enabled());
    }

    #[tokio::test]
    async fn poller_duration_auto_stop() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        // Duration 1 second, started 2 seconds ago
        write_toggle(&path, r#"{"jfr_enabled": true, "lookback_seconds": 300, "duration_seconds": 1}"#);
        let toggle = Arc::new(Toggle::new(|_, _| {}));
        let mut poller = TogglePoller::new(path.to_str().unwrap().to_string(), toggle.clone());

        // First poll: enables the toggle
        poller.poll().await;
        assert!(toggle.is_enabled());

        // Artificially set session_start_ms back 2 seconds
        poller.session_start_ms = crate::now_ms() - 2_100;

        // Second poll: duration exceeded, should disable
        poller.poll().await;
        assert!(!toggle.is_enabled());
        assert!(poller.duration_expired);
    }

    #[tokio::test]
    async fn poller_duration_expired_prevents_reenable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("toggle.json");
        write_toggle(&path, r#"{"jfr_enabled": true, "lookback_seconds": 300, "duration_seconds": 1}"#);

        let callback_count = Arc::new(Mutex::new(0u32));
        let toggle = Arc::new(Toggle::new({
            let cnt = Arc::clone(&callback_count);
            move |_, _| { *cnt.lock().unwrap() += 1; }
        }));
        let mut poller = TogglePoller::new(path.to_str().unwrap().to_string(), toggle.clone());

        // First poll: enable
        poller.poll().await;
        assert_eq!(*callback_count.lock().unwrap(), 1);

        // Simulate duration expiry
        poller.session_start_ms = crate::now_ms() - 2_100;
        poller.poll().await; // disables, sets duration_expired

        // Third poll: same file (jfr_enabled still true), but duration_expired blocks re-enable
        poller.poll().await;
        assert_eq!(*callback_count.lock().unwrap(), 1); // still 1, not re-enabled
    }

    // ── Acquire/Release ordering: happens-before across threads ──

    #[test]
    fn toggle_acquire_release_ensures_happens_before() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        let data = Arc::new(AtomicBool::new(false));
        let toggle = Arc::new(Toggle::new(|_, _| {}));

        let data_w = Arc::clone(&data);
        let toggle_w = Arc::clone(&toggle);
        let writer = std::thread::spawn(move || {
            data_w.store(true, Ordering::Relaxed); // write before enable
            toggle_w.enable(300, 0); // Release store
        });

        let toggle_r = Arc::clone(&toggle);
        let data_r = Arc::clone(&data);
        let reader = std::thread::spawn(move || {
            // Spin until we observe the enable
            while !toggle_r.is_enabled() {
                std::hint::spin_loop();
            }
            // Acquire load of enabled guarantees data write is visible
            data_r.load(Ordering::Relaxed)
        });

        writer.join().unwrap();
        let saw_data = reader.join().unwrap();

        assert!(
            saw_data,
            "Acquire/Release ordering: data written before enable() must be visible after is_enabled() returns true"
        );
    }
}
