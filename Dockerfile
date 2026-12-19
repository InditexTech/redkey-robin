# syntax=docker/dockerfile:1.7@sha256:a57df69d0ea827fb7266491f2813635de6f17269be881f696fbfdf2d83dda33e
# SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
#
# SPDX-License-Identifier: Apache-2.0

### Build stage

# Define the desired Golang version
ARG GOLANG_VERSION=1.27.2

# The base images, and the frontend of the syntax line, are pinned by digest (OpenSSF Scorecard, Pinned-Dependencies).
# The golang image only bootstraps the build: GOTOOLCHAIN makes go download the exact GOLANG_VERSION toolchain, verified
# against sum.golang.org, so the digest is not tied to the Go version and GOLANG_VERSION stays the only place that sets
# it. Refresh the digests now and then for the Debian patches (the multi-arch index, not the digest of one platform):
#   docker buildx imagetools inspect golang:trixie | grep -m1 Digest
#   docker buildx imagetools inspect debian:trixie-slim | grep -m1 Digest
#   docker buildx imagetools inspect docker/dockerfile:1.7 | grep -m1 Digest
FROM golang:trixie@sha256:9e90ede802d84ae4c908cea5ebd9751386bd5c925d94e51c45b38844341e4e50 AS builder
ARG GOLANG_VERSION
ENV GOTOOLCHAIN=go${GOLANG_VERSION}
RUN test "$(go env GOVERSION)" = "go${GOLANG_VERSION}" \
    || { echo "The Go toolchain in use ($(go env GOVERSION)) does not match GOLANG_VERSION (${GOLANG_VERSION})"; exit 1; }

# Set environment variables
ENV GOPROXY=https://proxy.golang.org,direct
ENV CGO_ENABLED=0

## Build the desired redis-client binary version

# Create a working directory for the redis client
WORKDIR /redis-client

# Install git to be able to clone the repository
RUN apt update && apt upgrade -y && apt install -y git

# Define the desired Redis client version
ARG REDIS_CLIENT_VERSION=8.10.2

# Clone the Redis repository, checkout the desired version and build redis-cli
RUN git clone https://github.com/redis/redis.git && \
    cd redis && \
    git checkout ${REDIS_CLIENT_VERSION} && \
    make redis-cli


## Build manager binary

# Create a working directory for the application
WORKDIR /app

# Copy the sibling operator checkout provided as a named build context.
COPY --from=redkey-operator . /redkey-operator

# Copy Go module files and download dependencies first for better caching
COPY go.mod go.sum ./

# Use the local operator checkout as a replace directive and download dependencies.
RUN go mod edit -replace github.com/inditextech/redkey-operator=/redkey-operator && \
    go mod download

# Copy the entire source code
COPY . .

# Build the Go application with version information
ARG VERSION=dev
RUN go build -ldflags "-X main.version=${VERSION}" -o robin ./cmd/


### Final stage

# Use a smaller base image for the final stage
FROM debian:trixie-slim@sha256:353279db7fe205451ab3aaf24621c31ce51c344b72fc8a1e9e8003dc03833747 AS final

# Install some useful tools
RUN apt update && apt upgrade -y && apt install -y curl procps

LABEL org.opencontainers.image.source="https://github.com/inditextech/redkey-robin"
LABEL org.opencontainers.image.description="Redkey Robin"

# Create a non-root user
RUN groupadd --gid 10000 robin && useradd --uid 10000 -g robin robin

# Copy the Go binary from the builder stage
COPY --from=builder /app/robin /robin

# Copy the redis-cli binary from the redis-client stage
COPY --from=builder /redis-client/redis/src/redis-cli /usr/local/bin/redis-cli

# Switch to the non-root user. Use the numeric UID:GID so the container runtime
# does not need to read /etc/passwd from the image rootfs to resolve the user at
# container-creation time (a name-based USER triggers that lookup, which can fail
# intermittently on some runtimes, e.g. containerd in kind).
USER 10000:10000

# Set the entry point
ENTRYPOINT ["/robin"]
