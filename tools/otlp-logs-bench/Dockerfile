#syntax=docker/dockerfile:1.7.1@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e

FROM debian:trixie-slim@sha256:8aa5a7bf5a1955bddbe7d74fcdd0b91ab30e74362a8b73af672b0481b35b44a0

ARG OTLP_LOGS_BENCH_BIN=otlp-logs-bench

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates libssl3 procps \
    && rm -rf /var/lib/{apt,dpkg,cache,log}

COPY --chmod=0755 ${OTLP_LOGS_BENCH_BIN} /usr/local/bin/otlp-logs-bench

LABEL org.opencontainers.image.source=https://github.com/spiceai/spiceai
LABEL ai.spice.harness.api-key=sent

WORKDIR /app

ENTRYPOINT ["/usr/local/bin/otlp-logs-bench"]
