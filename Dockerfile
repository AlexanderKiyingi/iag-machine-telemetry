# syntax=docker/dockerfile:1.7
FROM golang:1.25-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN set -eu; \
    mkdir -p /out; \
    for cmd in ./cmd/gateway ./cmd/ingest ./cmd/aggregate; do \
        name=$(basename $cmd); \
        CGO_ENABLED=0 GOOS=linux go build -trimpath \
            -ldflags="-s -w -X main.version=${VERSION}" \
            -o "/out/$name" "$cmd"; \
    done

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /app
COPY --from=build /out/ /app/
ENV ADDR=:4090 LOG_FORMAT=json
EXPOSE 4090 5037
# Default: HTTP ingest. One image, multiple binaries — pick one per service:
#
#   HTTP JSON ingest         :4090   /app/ingest      (this default)
#   MTP binary TCP           :5037   /app/gateway
#   Daily OEE + downtime     job     /app/aggregate
#
# CMD, not ENTRYPOINT. With ENTRYPOINT, Compose `command:` and Railway
# `startCommand` APPEND rather than replace — so `command: ["/app/gateway"]`
# would run `/app/ingest /app/gateway` and listen on the wrong port.
CMD ["/app/ingest"]
