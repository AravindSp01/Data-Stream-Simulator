# syntax=docker/dockerfile:1
# DataSim: one image holding the Rust engine/API and the built React UI.

# ---- UI -------------------------------------------------------------------
FROM node:22-bookworm-slim AS ui
WORKDIR /ui
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci
COPY frontend/ ./
RUN npm run build

# ---- engine ---------------------------------------------------------------
# DuckDB is not compiled here: the duckdb crate downloads DuckDB's official
# prebuilt libduckdb.so (from install.duckdb.org) and links against it.
FROM rust:1.97-bookworm AS engine
WORKDIR /src
# cache dependencies separately from the sources
COPY backend/Cargo.toml backend/Cargo.lock backend/build.rs ./
RUN mkdir src && echo 'fn main() {}' > src/main.rs && cargo build --release && rm -rf src
COPY backend/src ./src
RUN touch src/main.rs && cargo build --release \
 && cp "$(find target/duckdb-download -name libduckdb.so | head -n 1)" /src/libduckdb.so

# ---- runtime --------------------------------------------------------------
FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 ca-certificates tini \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=engine /src/target/release/datasim /app/datasim
COPY --from=engine /src/libduckdb.so /usr/local/lib/libduckdb.so
RUN ldconfig
COPY --from=ui /ui/dist /app/static
COPY backend/templates /app/templates
ENV DATASIM_DATA_DIR=/data \
    DATASIM_TEMPLATES_DIR=/app/templates \
    DATASIM_STATIC_DIR=/app/static \
    DATASIM_ADDR=0.0.0.0:8080
VOLUME /data
EXPOSE 8080
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["/app/datasim"]
