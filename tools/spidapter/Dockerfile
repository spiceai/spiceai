#syntax=docker/dockerfile:1.7.1@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979

ARG SPIDAPTER_BIN=spidapter

RUN apt-get update \
    && apt-get install --yes --no-install-recommends ca-certificates libssl3 \
    && rm -rf /var/lib/{apt,dpkg,cache,log}

COPY --chmod=0755 ${SPIDAPTER_BIN} /usr/local/bin/spidapter
COPY scenarios /app/scenarios

WORKDIR /app

ENV SPIDAPTER_SCENARIO_BASE_PATH=/app/scenarios

ENTRYPOINT ["/usr/local/bin/spidapter"]
