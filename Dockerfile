FROM rust:1-alpine AS build
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src src
RUN cargo build --release --locked

FROM scratch
COPY --from=build /app/target/release/board-mcp /board-mcp
USER 65534
ENV BOARD_ADDR=0.0.0.0:7331
EXPOSE 7331
STOPSIGNAL SIGINT
ENTRYPOINT ["/board-mcp"]
