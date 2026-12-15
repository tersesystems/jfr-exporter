# jfr-exporter

`jfr-exporter` is a Rust sidecar that copies completed JDK Flight Recorder (JFR)
files to S3 on demand.

Suppose you run a Java checkout service on Kubernetes. Your monitoring system
alerts you that 5% of checkout requests took more than two seconds over the
last five minutes. By the time you open the dashboard, response times are
back to normal. What was the JVM doing during those five minutes?

If you run JFR continuously, you can check the recording for threads waiting
on a lock or long garbage collection pauses. But the recording lives on local
disk. You can lose it when the JVM rotates out old files or Kubernetes
replaces the pod.

**Keep recording locally. Turn on uploads when you need the history.** The
sidecar reads completed files (called chunks) from a directory it shares with
the JVM. Once they're in S3, you can investigate even after the pod is gone.

## Why upload chunks instead of streaming events?

A JFR recording is a sequence of self-contained chunks. Each chunk has a
header, the recorded events, metadata describing their types, and constant
pools for values that many events share, such as method names and stack
traces. You can open a single completed chunk as a recording. Gunnar Morling
illustrates the layout in [The JDK Flight Recorder File Format](https://www.morling.dev/blog/jdk-flight-recorder-file-format/).

Event streaming works well when you know what to monitor, such as the
duration of each garbage collection pause. When you're investigating a slow
checkout, you may only discover later that you also need the stack traces
of threads waiting on a lock.

The Rust sidecar can preserve all the events the JVM recorded by copying
the chunk. Decoding every event and encoding it again as JSON would use
extra CPU and repeat the same method names and stack frames in the upload.
Marcus Hirt explains [how JFR shares data across events](https://hirt.se/blog/?p=1318)
and [measures the cost of serializing a full profiling recording through the streaming API](https://hirt.se/blog/?p=1239).

## How it works

```
JVM pod
  ├── app container   (JFR always on, writes chunks to a shared directory/emptyDir)
  └── jfr-exporter sidecar
        ├── backfill: on toggle OFF→ON, upload existing closed chunks
        │             within lookback_seconds to S3 (parallel, bounded)
        └── scan: every 5s while enabled, upload unmarked closed chunks
```

With `lookback_seconds` set to `300`, the initial backfill selects closed chunks
that started in the previous five minutes. Subsequent scans can also upload
older unmarked chunks still on disk.

S3 key layout:

```
s3://bucket/{prefix}/service={s}/pod={pod}/year={YYYY}/month={MM}/day={DD}/{stem}.jfr[.zst]
```

**Toggle polling:** every 30s, reads a JSON toggle file
(`{"jfr_enabled": true, "lookback_seconds": 300}`). Absent, malformed, or
missing-field files are treated as off.

**Chunk detection:** a chunk is considered closed when the state byte (offset
64) is `0x00` and the declared chunk size (offset 8) equals the actual file
size. Chunks are uploaded at most once — per-chunk marker files (`.uploaded` /
`.failed`) beside the chunk record state, and the scanner sweeps orphaned
markers and stale `.failed` markers (older than 10 min) each tick.

**Upload pipeline:** optional zstd compression → S3 `PutObject` with exponential
backoff (default 3 attempts, jittered). An optional `jfr-redact` binary can
shell out to redact sensitive data before upload.

**Graceful shutdown:** SIGINT or SIGTERM triggers a drain loop that keeps
scanning for up to `JFR_EXPORTER_SHUTDOWN_DRAIN_MS` (default 35s) so in-flight
chunks are not lost.

### How to upload more frequently

The sidecar scans every five seconds by default, but it skips the chunk
the JVM is still writing. If the checkout incident is in that chunk, you
won't see it in S3 until the JVM closes the chunk and the sidecar uploads it.

To make the JVM rotate chunks more often, lower `maxchunksize` on the
**application JVM**. This example reduces the limit from the
[JDK 25 default of 12 MB](https://docs.oracle.com/en/java/javase/25/docs/specs/man/java.html#advanced-runtime-options-for-java)
to 2 MB.

```text
-XX:FlightRecorderOptions=maxchunksize=2M
```

At the same recording rate, smaller chunks fill sooner. A quiet service
can still take minutes to fill a chunk. Smaller chunks also repeat metadata
more often and generate more S3 PUT requests per hour of recording.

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
| `JFR_EXPORTER_S3_BUCKET` | *(required)* | Target S3 bucket |
| `JFR_EXPORTER_S3_PREFIX` | `jfr-raw` | Key prefix |
| `JFR_EXPORTER_S3_REGION` | — | AWS region |
| `JFR_EXPORTER_S3_ENDPOINT` | — | Custom endpoint (e.g. AWS Emulator; enables path-style addressing) |
| `JFR_EXPORTER_REDACT_PATH` | — | Path to a `jfr-redact` binary; empty disables redaction |
| `JFR_EXPORTER_RETRY_MAX_ATTEMPTS` | `3` | S3 PutObject retry attempts |
| `JFR_EXPORTER_RETRY_BASE_DELAY_MS` | `1000` | Exponential backoff base delay |
| `JFR_EXPORTER_RETRY_MAX_JITTER_MS` | `30000` | Retry jitter cap |
| `JFR_EXPORTER_TOGGLE_POLL_MS` | `30000` | Toggle file poll interval |
| `JFR_EXPORTER_SCAN_INTERVAL_MS` | `5000` | Directory scan interval |
| `JFR_EXPORTER_UPLOAD_THREADS` | `cpu*2`, max `8` | Parallel upload concurrency |
| `JFR_EXPORTER_SHUTDOWN_DRAIN_MS` | `35000` | Drain window on SIGINT/SIGTERM |

`AWS_REGION` / `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` are read by the AWS
SDK as usual. Logging goes to stderr via `tracing`; set `RUST_LOG` to override
the default `jfr_exporter=info` filter.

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

The Docker image bundles the optional
[jfr-redact](https://github.com/parttimenerd/jfr-redact) GraalVM binary; enable
it per-container by setting
`JFR_EXPORTER_REDACT_PATH=/usr/local/bin/jfr-redact`.

## Local development with AWS Emulator

The `#[ignore]`-gated integration tests run against [AWS Emulator](https://github.com/aws/aws-emulator), AWS's official local emulator of the AWS APIs.

```sh
dev/run-aws-emulator.sh up          # build + run the emulator, write dev/aws-emulator.env
source dev/aws-emulator.env         # endpoint, generated credentials, CA bundle, JFR_EXPORTER_* vars
cargo test --locked -- --ignored    # the S3 integration tests
dev/run-aws-emulator.sh down
```

Requires Docker (any architecture; the script picks the matching emulator
package). The emulator keeps state in memory only and regenerates credentials
and its CA certificate on every start — always `source dev/aws-emulator.env`
after an `up`. The tests create the `jfr-exporter-test` bucket themselves when
missing.

One gotcha: the Rust SDK does not read `AWS_CA_BUNDLE` (that's for the CLI and
other SDKs) — its TLS trust loading honors `SSL_CERT_FILE`, which
`dev/aws-emulator.env` also exports.

## License

Distributed under the [MIT license](LICENSE).