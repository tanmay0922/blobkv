# Build stage: compile a static binary. modernc.org/sqlite is pure Go, so no
# C compiler is needed (CGO_ENABLED=0).
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /blobkv .
# An empty data directory, so the volume is created owned by the non-root user.
RUN mkdir /data

# Run stage: just the binary on a minimal image with no shell, running as
# a non-root user.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /blobkv /blobkv
COPY --from=build --chown=65532:65532 /data /data
VOLUME /data
EXPOSE 6380
ENTRYPOINT ["/blobkv", "-addr", "0.0.0.0:6380", "-data", "/data"]
