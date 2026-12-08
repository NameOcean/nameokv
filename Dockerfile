# syntax=docker/dockerfile:1
#
# NameoKV container image: a static (musl) binary on a distroless base,
# running as a non-root user with its data in /data.
#
#   docker build -t nameokv .
#   docker run -p 6379:6379 -v nameokv:/data nameokv [--requirepass ...]
#
# Settings come from packaging/docker.conf, copied to
# /etc/nameokv/nameokv.conf; flags after the image name are added on top.
# Like the reference server's official image it listens on all interfaces
# with protected mode off, since the container's network is the boundary:
# publish the port only where you mean to, or set --requirepass.
#
# The release workflow builds the image from its prebuilt binaries instead
# of compiling again: --build-arg BINARY=dist with dist/linux-<arch>/.

ARG BINARY=build

FROM rust:1-alpine AS build
RUN apk add --no-cache musl-dev build-base
WORKDIR /src
COPY . .
ARG NAMEOKV_GIT_SHA=""
ENV NAMEOKV_GIT_SHA=${NAMEOKV_GIT_SHA}
RUN cargo build --release --locked --bin nameokv-server \
 && mkdir /out && cp target/release/nameokv-server /out/

FROM scratch AS dist
ARG TARGETARCH
COPY dist/linux-${TARGETARCH}/nameokv-server /out/nameokv-server

FROM ${BINARY} AS binary

FROM busybox:stable AS dirs
RUN mkdir -p /data && chown 65532:65532 /data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=binary --chmod=755 /out/nameokv-server /usr/local/bin/nameokv-server
COPY --from=dirs /data /data
COPY packaging/docker.conf /etc/nameokv/nameokv.conf
VOLUME /data
WORKDIR /data
EXPOSE 6379
ENTRYPOINT ["/usr/local/bin/nameokv-server", "/etc/nameokv/nameokv.conf"]
