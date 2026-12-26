# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder
WORKDIR /src
COPY go.mod ./
COPY cmd/ ./cmd/
COPY internal/ ./internal/
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/opencode-free ./cmd/opencode-free

FROM oven/bun:1.4.4-alpine AS bun-alpine
FROM oven/bun:1.4.4 AS bun-glibc

# 轻量纯代理镜像（适用于自定义代理池 proxies.txt / PROXY_LIST 场景）
FROM alpine:3.21 AS lite
RUN apk add --no-cache ca-certificates tzdata libstdc++
WORKDIR /app
COPY --from=builder /out/opencode-free /usr/local/bin/opencode-free
COPY --from=bun-alpine /usr/local/bin/bun /usr/local/bin/bun

VOLUME ["/app/data"]
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8000/health >/dev/null || exit 1
ENTRYPOINT ["opencode-free", "serve"]

# 一体化含 Cloudflare WARP 镜像（支持单容器内本地 SOCKS5 出站与 429 自动换 IP）
FROM ubuntu:24.04 AS warp
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    dbus \
    gnupg \
    libstdc++6 \
    lsb-release \
    && curl -fsSL https://pkg.cloudflareclient.com/pubkey.gpg | gpg --yes --dearmor --output /usr/share/keyrings/cloudflare-warp-archive-keyring.gpg \
    && echo "deb [signed-by=/usr/share/keyrings/cloudflare-warp-archive-keyring.gpg] https://pkg.cloudflareclient.com/ $(lsb_release -cs) main" > /etc/apt/sources.list.d/cloudflare-client.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends cloudflare-warp \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=builder /out/opencode-free /usr/local/bin/opencode-free
COPY --from=bun-glibc /usr/local/bin/bun /usr/local/bin/bun

RUN printf '#!/bin/sh\nset -e\nmkdir -p /run/dbus\nrm -f /run/dbus/pid\ndbus-daemon --system --fork\nwarp-svc >/var/log/warp-svc.log 2>&1 &\nsleep 3\nfor i in 1 2 3 4 5; do\n  warp-cli --accept-tos registration show >/dev/null 2>&1 && break\n  warp-cli --accept-tos registration new >/dev/null 2>&1 && break\n  sleep 2\ndone\nwarp-cli --accept-tos mode proxy >/dev/null 2>&1 || warp-cli --accept-tos set-mode proxy >/dev/null 2>&1 || true\nwarp-cli --accept-tos proxy port 40000 >/dev/null 2>&1 || true\nwarp-cli --accept-tos connect >/dev/null 2>&1 || true\nsleep 2\nexec opencode-free serve\n' > /usr/local/bin/entrypoint.sh \
    && chmod +x /usr/local/bin/entrypoint.sh

VOLUME ["/app/data"]
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=5s --start-period=15s --retries=3 \
    CMD curl -fsS http://127.0.0.1:8000/health >/dev/null || exit 1
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
