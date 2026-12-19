# Build from the repository root, since the server builds the core beside it:
#   docker build -f server/Dockerfile -t openboard-server .
FROM rust:1-bookworm AS build
WORKDIR /src
COPY core ./core
COPY server ./server
WORKDIR /src/server
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 --home-dir /data openboard \
    && mkdir /data && chown openboard /data
COPY --from=build /src/server/target/release/openboard-server /usr/local/bin/openboard-server
ENV OPENBOARD_DATA=/data
USER openboard
VOLUME /data
EXPOSE 8787
ENTRYPOINT ["openboard-server"]
CMD ["serve"]
