# syntax=docker/dockerfile:1
# The compiler runs on the build machine's own architecture. Another target
# architecture is cross-compiled; emulating rustc is an order of magnitude slower.
# The tests still execute as target-architecture binaries: the build machine's
# binfmt handler runs them against the target's C library installed below.
FROM --platform=$BUILDPLATFORM rust:1.100.1-slim-trixie AS build
ARG BUILDARCH
ARG TARGETARCH
WORKDIR /src
RUN --mount=type=tmpfs,target=/var/lib/apt/lists \
    --mount=type=tmpfs,target=/var/cache/apt/archives \
    : > /cross.env && \
    if [ "$TARGETARCH" != "$BUILDARCH" ]; then \
      case "$TARGETARCH" in \
        amd64) rust=x86_64-unknown-linux-gnu gnu=x86_64-linux-gnu package=gcc-x86-64-linux-gnu libc=libc6-dev-amd64-cross ;; \
        arm64) rust=aarch64-unknown-linux-gnu gnu=aarch64-linux-gnu package=gcc-aarch64-linux-gnu libc=libc6-dev-arm64-cross ;; \
        *) echo "Unsupported target architecture: $TARGETARCH" >&2; exit 1 ;; \
      esac && \
      dpkg --add-architecture "$TARGETARCH" && \
      apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        "$package" "$libc" "libc6:$TARGETARCH" "libgcc-s1:$TARGETARCH" && \
      rustup target add "$rust" && \
      underscored="$(printf '%s' "$rust" | tr - _)" && \
      { echo "export CARGO_BUILD_TARGET=$rust"; \
        echo "export CARGO_TARGET_$(printf '%s' "$underscored" | tr '[:lower:]' '[:upper:]')_LINKER=$gnu-gcc"; \
        echo "export CC_$underscored=$gnu-gcc AR_$underscored=$gnu-ar"; } > /cross.env; \
    fi
COPY Cargo.toml Cargo.lock ./
COPY ingest/Cargo.toml ./ingest/
COPY ingest/src ./ingest/src
COPY src ./src
COPY tests ./tests
ARG CARGO_BUILD_JOBS=2
# Release and CI images run the test suite as part of the build. A local
# development image (BREAKTEST_ENVIRONMENT=development, as ./build.sh passes it)
# only compiles; ./run_all_tests.sh runs the same tests there.
ARG BREAKTEST_ENVIRONMENT=production
RUN --mount=type=cache,id=breaktest-db-target-${TARGETARCH},target=/src/target,sharing=locked --mount=type=cache,target=/usr/local/cargo/registry find src ingest/src tests -type f -exec touch {} + && . /cross.env && \
    if [ "$BREAKTEST_ENVIRONMENT" != development ]; then cargo test --release --locked -- --test-threads=1; fi && \
    cargo build --release --locked --bin btdb --bin btdb-cli && \
    cp "target/${CARGO_BUILD_TARGET:+$CARGO_BUILD_TARGET/}release/btdb" "target/${CARGO_BUILD_TARGET:+$CARGO_BUILD_TARGET/}release/btdb-cli" /tmp/
COPY --chmod=755 tools/release/breaktest-db /tmp/breaktest-db
# Installations that still run TimescaleDB copy its results with the self-host
# copier, which is Python and encodes through this binary. It has an image of its
# own (--target migration), so the storage image below ships no interpreter.
FROM python:3.13-slim-trixie AS migration
RUN pip install --no-cache-dir psycopg2-binary==2.9.11 pymongo==4.16.0 zstandard==0.25.0
COPY --from=build --chmod=755 /tmp/btdb /tmp/btdb-cli /tmp/breaktest-db /usr/local/bin/
ENTRYPOINT ["python3", "-u", "/migration/auto.py"]

FROM debian:trixie-slim AS runtime
COPY LICENSE /usr/share/doc/breaktest-db/LICENSE
# Bound glibc arena retention under concurrent ingestion and live queries.
ENV MALLOC_ARENA_MAX=8
# New named volumes inherit ownership for the unprivileged storage services.
RUN mkdir /data && chown 1000:1000 /data
ENTRYPOINT ["btdb"]
CMD ["--data-dir", "/data", "--listen", "0.0.0.0:8099"]

# Release jobs supply the tested archive contents as the build context.
FROM runtime AS packaged
ARG TARGETARCH
ARG VERSION
COPY --chmod=755 ${TARGETARCH}/btdb ${TARGETARCH}/btdb-cli ${TARGETARCH}/breaktest-db /usr/local/bin/
RUN test "$(btdb --version)" = "BreakTest DB $VERSION" && btdb --help | grep -q 'Usage: btdb'

FROM runtime AS server
COPY --from=build --chmod=755 /tmp/btdb /tmp/btdb-cli /tmp/breaktest-db /usr/local/bin/
