# Cross-compiles on the build machine, so other platforms need no emulation.
FROM --platform=$BUILDPLATFORM rust:1-alpine AS build
ARG TARGETARCH
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN case $TARGETARCH in amd64) arch=x86_64 ;; arm64) arch=aarch64 ;; *) exit 1 ;; esac \
    && target=$arch-unknown-linux-musl \
    && rustup target add $target \
    && RUSTFLAGS="-C linker=rust-lld" cargo build --release --locked --target $target \
    && cp target/$target/release/board-mcp /board-mcp

FROM scratch
LABEL org.opencontainers.image.source=https://github.com/daniel100097/Board-mcp
COPY --from=build /board-mcp /board-mcp
USER 65534
ENV BOARD_ADDR=0.0.0.0:7331
EXPOSE 7331
STOPSIGNAL SIGINT
ENTRYPOINT ["/board-mcp"]
