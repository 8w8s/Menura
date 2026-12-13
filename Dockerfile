# Menura relay, built from the workspace so the shipped binary matches Cargo.lock.
# There is no TLS in the image on purpose: a platform edge terminates TLS and
# forwards the ws:// upgrade, which is what Northflank/Render do.

FROM rust:1-slim AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --locked -p menura-server

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --no-create-home menura
COPY --from=builder /src/target/release/menura-server /usr/local/bin/menura-server
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod 0755 /usr/local/bin/docker-entrypoint.sh
USER menura

# 8080: the Wisp/Menura websocket relay, the port a platform publishes.
# 9090: GET /metrics, reachable only if the platform publishes it too.
EXPOSE 8080 9090

# Egress stays deny by default: public targets are allowed, loopback, private
# and CGNAT targets are not. MENURA_EGRESS_OPEN=1 drops that guard, so it is a
# lab switch and not a public default. Extensions stay on (do not set
# MENURA_DISABLE_EXTENSIONS) so wisp+menura and 0x48 NATIVE negotiate.
ENV MENURA_METRICS_ADDR=0.0.0.0:9090 \
    MENURA_MOTD="menura relay"

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
