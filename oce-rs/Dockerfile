# syntax=docker/dockerfile:1
# 构建上下文为 oce-rs/：docker build -t oce-rs oce-rs

# ---- 构建层 ----
FROM rust:1-bookworm AS builder
WORKDIR /src

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY tools ./tools

# 提交号（`oce --version` 与 /version 的 commit）：上下文里没有 .git，由 --build-arg OCE_GIT_COMMIT=<sha> 传入，
# 不传时为 unknown。ARG 在下面的 RUN 里是环境变量，由 build.rs 读取。
ARG OCE_GIT_COMMIT=

# 依赖层缓存：用 BuildKit 缓存挂载保留 cargo registry 与 target，
# 源码改动只触发增量编译；挂载内容不进镜像，所以产物必须在同一个 RUN 内拷出。
# --locked：Cargo.lock 与 Cargo.toml 不一致直接失败。
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --bin oce \
    && install -D target/release/oce /out/oce

# ---- 运行层 ----
FROM debian:bookworm-slim AS runtime

# ca-certificates：调用 https 的嵌入/重排/LLM 服务与 Milvus REST 需要根证书（reqwest 用 rustls）。
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /data --shell /usr/sbin/nologin oce \
    && mkdir -p /data \
    && chown oce:oce /data

COPY --from=builder /out/oce /usr/local/bin/oce

USER oce
WORKDIR /data
# 个人模式默认值（SQLite、嵌入式向量库文件 oce_vectors.db、不启 worker）都落在 --data-dir 下。
VOLUME ["/data"]
EXPOSE 8986

# 运行层没有 curl：用 bash 内建的 /dev/tcp 请求 /health（该路径免鉴权）。
HEALTHCHECK --interval=15s --timeout=5s --start-period=20s --retries=5 \
    CMD ["bash", "-c", "exec 3<>/dev/tcp/127.0.0.1/8986 && printf 'GET /health HTTP/1.0\\r\\n\\r\\n' >&3 && head -n1 <&3 | grep -q ' 200 '"]

CMD ["oce", "serve", "--data-dir", "/data", "--host", "0.0.0.0", "--port", "8986"]
