FROM node:24-bookworm AS build

ARG PROTOC_VERSION=35.0

ARG TARGETARCH
RUN set -eux; \
  case "${TARGETARCH}" in \
    amd64) PROTOC_ZIP=linux-x86_64 ;; \
    arm64) PROTOC_ZIP=linux-aarch_64 ;; \
    *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
  esac; \
  apt-get update && apt-get install -y --no-install-recommends curl unzip ca-certificates \
  && rm -rf /var/lib/apt/lists/* \
  && curl -fsSL "https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-${PROTOC_ZIP}.zip" -o /tmp/protoc.zip \
  && unzip -q /tmp/protoc.zip -d /usr/local && rm /tmp/protoc.zip

WORKDIR /workspace
COPY proto ./proto
COPY scripts/gen-proto-ts.sh ./scripts/gen-proto-ts.sh
COPY apps/gateway/package.json apps/gateway/package-lock.json ./apps/gateway/
WORKDIR /workspace/apps/gateway
RUN npm ci

COPY apps/gateway/ ./
RUN mkdir -p /workspace/tools/protoc-${PROTOC_VERSION}/bin \
  && ln -sf "$(which protoc)" /workspace/tools/protoc-${PROTOC_VERSION}/bin/protoc \
  && chmod +x /workspace/scripts/gen-proto-ts.sh \
  && npm run build

FROM node:24-bookworm-slim
WORKDIR /app
ENV NODE_ENV=production
COPY --from=build /workspace/proto /proto
COPY --from=build /workspace/apps/gateway/package.json /workspace/apps/gateway/package-lock.json ./
COPY --from=build /workspace/apps/gateway/node_modules ./node_modules
COPY --from=build /workspace/apps/gateway/dist ./dist
EXPOSE 8080
CMD ["node", "-r", "./dist/tracing.js", "dist/main.js"]
