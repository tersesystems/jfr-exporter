FROM alpine:3.20
ARG JFR_REDACT_VERSION=0.3.0

# ca-certificates: HTTPS to S3; gcompat: glibc compat for jfr-redact GraalVM binary
RUN apk add --no-cache ca-certificates gcompat

# jfr-redact GraalVM native binary (optional — JFR_EXPORTER_REDACT_PATH must be set to use)
ADD "https://github.com/parttimenerd/jfr-redact/releases/download/v${JFR_REDACT_VERSION}/jfr-redact" /usr/local/bin/jfr-redact
RUN chmod +x /usr/local/bin/jfr-redact

# Binary is staged here by ./build-docker.sh (or copied manually from
# target/<target>/release/jfr-exporter) before docker build.
COPY jfr-exporter /usr/local/bin/jfr-exporter

ENTRYPOINT ["/usr/local/bin/jfr-exporter"]
