# jfr-exporter

Rust sidecar for on-demand JFR (Java Flight Recorder) diagnostics: an operator toggles recording on for a service, and this sidecar uploads the JFR chunk files already on disk — and every chunk closed afterwards — to S3, zstd-compressed, so a downstream writer can parse them.

The always-on nature of JFR means the toggle-on backfill captures not just the moment you flipped the switch, but everything leading up to it: point `--jfr-dir` at a live JFR repository, set `lookback_seconds`, and you get the full history the JVM kept on disk.

## How it works

```
JVM pod
  ├── app container   (JFR always on, writes chunks to a shared directory/emptyDir)
  └── jfr-exporter sidecar
        ├── backfill: on toggle OFF→ON, upload existing closed chunks
        │             within lookback_seconds to S3 (parallel, bounded)
        └── tail: every 5s while enabled, upload newly closed chunks
```

S3 key layout:

```
s3://bucket/{prefix}/service={s}/pod={pod}/year={YYYY}/month={MM}/day={DD}/{stem}.jfr[.zst]
```

**Toggle polling:** every 30s, reads a JSON toggle file (`{"jfr_enabled": true, "lookback_seconds": 300}`). Absent, malformed, or missing-field files are treated as off.

**Chunk detection:** a chunk is considered closed when the state byte (offset 64) is `0x00` and the declared chunk size (offset 8) equals the actual file size. Chunks are uploaded at most once — per-chunk marker files (`.uploaded` / `.failed`) beside the chunk record state, and the scanner sweeps orphaned markers and stale `.failed` markers (older than 10 min) each tick.

**Upload pipeline:** optional zstd compression → S3 `PutObject` with exponential backoff (default 3 attempts, jittered). An optional `jfr-redact` binary can shell out to redact sensitive data before upload.

**Graceful shutdown:** SIGINT or SIGTERM triggers a drain loop that keeps scanning for up to `FLIGHTPATH_SHUTDOWN_DRAIN_MS` (default 35s) so in-flight chunks are not lost.

## Usage

```sh
jfr-exporter --jfr-dir /jfr --toggle /config/toggle.json --service customers --pod customers --compress
```

| Flag | Description |
|------|-------------|
| `--jfr-dir` | JFR repository directory (required) |
| `--toggle` | Toggle JSON file path (required) |
| `--service` | Service label for the S3 key (required) |
| `--pod` | Pod label for the S3 key (required) |
| `--compress` | Compress chunks with zstd before upload (`.jfr.zst` keys) |

### Configuration (environment variables)

| Variable | Default | Description |
|----------|---------|-------------|
| `FLIGHTPATH_S3_BUCKET` | *(required)* | Target S3 bucket |
| `FLIGHTPATH_S3_PREFIX` | `jfr-raw` | Key prefix |
| `FLIGHTPATH_S3_REGION` | — | AWS region |
| `FLIGHTPATH_S3_ENDPOINT` | — | Custom endpoint (e.g. AWS Emulator; enables path-style addressing) |
| `FLIGHTPATH_REDACT_PATH` | — | Path to a `jfr-redact` binary; empty disables redaction |
| `FLIGHTPATH_RETRY_MAX_ATTEMPTS` | `3` | S3 PutObject retry attempts |
| `FLIGHTPATH_RETRY_BASE_DELAY_MS` | `1000` | Exponential backoff base delay |
| `FLIGHTPATH_RETRY_MAX_JITTER_MS` | `30000` | Retry jitter cap |
| `FLIGHTPATH_TOGGLE_POLL_MS` | `30000` | Toggle file poll interval |
| `FLIGHTPATH_SCAN_INTERVAL_MS` | `5000` | Directory scan interval |
| `FLIGHTPATH_UPLOAD_THREADS` | `cpu*2`, max `8` | Parallel upload concurrency |
| `FLIGHTPATH_SHUTDOWN_DRAIN_MS` | `35000` | Drain window on SIGINT/SIGTERM |

`AWS_REGION` / `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` are read by the AWS SDK as usual. Logging goes to stderr via `tracing`; set `RUST_LOG` to override the default `jfr_exporter=info` filter.

## Building

```sh
# Local native build + tests
cargo build --release --locked
cargo test --locked

# Cross-compile for linux/arm64 musl (Docker runtime)
./build-linux.sh

# Cross-compile + stage + build the Docker image (alpine, ~11MB + jfr-redact)
./build-docker.sh
```

The Docker image bundles the optional [jfr-redact](https://github.com/parttimenerd/jfr-redact) GraalVM binary; enable it per-container by setting `FLIGHTPATH_REDACT_PATH=/usr/local/bin/jfr-redact`.

## Local development with AWS Emulator

The `#[ignore]`-gated integration tests run against [AWS Emulator](https://github.com/aws/aws-emulator), AWS's official local emulator of the AWS APIs.

```sh
dev/run-aws-emulator.sh up          # build + run the emulator, write dev/aws-emulator.env
source dev/aws-emulator.env         # endpoint, generated credentials, CA bundle, FLIGHTPATH_* vars
cargo test --locked -- --ignored    # the S3 integration tests
dev/run-aws-emulator.sh down
```

Requires Docker (any architecture; the script picks the matching emulator package). The emulator keeps state in memory only and regenerates credentials and its CA certificate on every start — always `source dev/aws-emulator.env` after an `up`. The tests create the `jfr-exporter-test` bucket themselves when missing.

One gotcha: the Rust SDK does not read `AWS_CA_BUNDLE` (that's for the CLI and other SDKs) — its TLS trust loading honors `SSL_CERT_FILE`, which `dev/aws-emulator.env` also exports.

## License

Distributed under the [MIT license](LICENSE). Part of the flightpath JFR diagnostics pipeline.
