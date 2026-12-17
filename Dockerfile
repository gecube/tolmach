# syntax=docker/dockerfile:1.7
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p tolmach-server \
 && cp target/release/tolmach /tolmach

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /tolmach /usr/local/bin/tolmach
EXPOSE 8080
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/tolmach"]
CMD ["serve", "--config", "/etc/tolmach/tolmach.toml", "--log-json"]
