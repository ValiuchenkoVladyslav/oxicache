# oxicache server image; works with docker and podman:
#   podman build -t oxicache .
#   podman run --rm --security-opt seccomp=unconfined -p 4433:4433 \
#     -e OXICACHE_TOKEN=s3cret -e OXICACHE_ZONE=a -e OXICACHE_NAME=cache-0 oxicache
# Configure with OXICACHE_* environment variables or flags (`oxicache-server --help`).

FROM docker.io/library/rust:1-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
RUN cargo build --release --locked -p oxicache-server

# Distroless: glibc and libgcc_s, all the binary links (the server tunes
# glibc's allocator; AWS-LC, for TLS, is linked in). No shell or package
# manager; `nonroot` runs as uid 65532. Same Debian release as the build
# stage, so the glibc matches.
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /src/target/release/oxicache-server /usr/local/bin/oxicache-server
# The per-thread tcache holds 7 chunks per size class by default; a 16-item
# write batch retires entries in bursts that overflow it into the arena's
# slow path. 1024 costs at most a few hundred KiB per thread and measured
# -20 % server CPU/req on the eviction-heavy profile (docs/performance.md,
# round 14). Env-only: glibc reads it at startup.
ENV GLIBC_TUNABLES=glibc.malloc.tcache_count=1024
EXPOSE 4433
ENTRYPOINT ["/usr/local/bin/oxicache-server"]
