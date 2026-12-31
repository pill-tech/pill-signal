# The Linux release binary: static, against musl, so one file runs on every
# distribution. scripts/build-release.sh runs this.

FROM rust:1.98.1-alpine3.24@sha256:7cc1c22d77d9432f7fe012a70e6d3e555af54c2a6832700ed7d553f1769ae89f AS libsignal-build
RUN apk add --no-cache bash git make cmake protoc protobuf-dev musl-dev g++ clang-dev linux-headers
COPY scripts/build-libsignal.sh scripts/libsignal.env /src/scripts/
# Build scripts load libclang, which a static program cannot. This is about
# those programs: the archive is linked statically below all the same.
ENV LIBSIGNAL_RUSTFLAGS="-Ctarget-feature=-crt-static"
RUN /src/scripts/build-libsignal.sh /out

# On its own so it can be exported, kept, and given back with
# --build-context libsignal=<dir>.
FROM scratch AS libsignal
COPY --from=libsignal-build /out/ /

FROM golang:1.27.5-alpine3.24@sha256:73ccbb50bd7aee45389a12248d61e76f144a841429551fd6208201b535b09868 AS go-build
RUN apk add --no-cache bash build-base zlib-dev zlib-static
ENV GOTOOLCHAIN=local GOFLAGS=-mod=readonly
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download && go mod verify
COPY cmd cmd
COPY internal internal
COPY scripts scripts
COPY --from=libsignal / /lib-signal/
# musl gives a thread 128 KB of stack unless the program asks for more, and
# libsignal's post-quantum and zero-knowledge steps run on such threads.
ENV LIBSIGNAL_DIR=/lib-signal EXTRA_TAGS=netgo,osusergo
ENV EXTRA_LDFLAGS='-linkmode external -extldflags "-static -Wl,-z,stack-size=8388608"'
RUN scripts/build-binary.sh /out/pill-signal

# The tests, linked as the release is. (The race detector needs glibc.)
FROM go-build AS test
RUN . scripts/env.sh && go test -ldflags "$EXTRA_LDFLAGS" -timeout 10m ./...

FROM scratch AS binary
COPY --from=go-build /out/pill-signal /
