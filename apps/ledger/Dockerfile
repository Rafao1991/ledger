FROM eclipse-temurin:25-jdk-jammy AS build

ARG PROTOC_VERSION=35.0
ARG GRPC_JAVA_VERSION=1.83.1

ARG TARGETARCH
RUN set -eux; \
  case "${TARGETARCH}" in \
    amd64) PROTOC_ZIP=linux-x86_64; GRPC_JAVA=linux-x86_64.exe ;; \
    arm64) PROTOC_ZIP=linux-aarch_64; GRPC_JAVA=linux-aarch_64.exe ;; \
    *) echo "unsupported TARGETARCH=${TARGETARCH}" >&2; exit 1 ;; \
  esac; \
  apt-get update && apt-get install -y --no-install-recommends curl unzip ca-certificates bash \
  && rm -rf /var/lib/apt/lists/* \
  && curl -fsSL https://download.clojure.org/install/linux-install-1.12.0.1479.sh | bash \
  && curl -fsSL "https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-${PROTOC_ZIP}.zip" -o /tmp/protoc.zip \
  && unzip -q /tmp/protoc.zip -d /usr/local && rm /tmp/protoc.zip \
  && curl -fsSL "https://repo1.maven.org/maven2/io/grpc/protoc-gen-grpc-java/${GRPC_JAVA_VERSION}/protoc-gen-grpc-java-${GRPC_JAVA_VERSION}-${GRPC_JAVA}" -o /usr/local/bin/protoc-gen-grpc-java \
  && chmod +x /usr/local/bin/protoc-gen-grpc-java

WORKDIR /workspace
COPY deps.edn ./
COPY apps/ledger ./apps/ledger
COPY libs ./libs
COPY proto ./proto
COPY scripts/gen-proto.sh ./scripts/gen-proto.sh

# gen-proto.sh prefers tools/protoc-*; symlink system protoc so the script is happy
RUN mkdir -p tools/protoc-${PROTOC_VERSION}/bin \
  && ln -sf "$(which protoc)" tools/protoc-${PROTOC_VERSION}/bin/protoc \
  && chmod +x scripts/gen-proto.sh \
  && ./scripts/gen-proto.sh \
  && cd apps/ledger && clojure -P -M:core

FROM eclipse-temurin:25-jre-jammy

RUN apt-get update \
  && apt-get install -y --no-install-recommends bash curl \
  && rm -rf /var/lib/apt/lists/* \
  && curl -fsSL https://download.clojure.org/install/linux-install-1.12.0.1479.sh | bash

WORKDIR /workspace
COPY --from=build /workspace /workspace
COPY --from=build /root/.m2 /root/.m2

ARG OTEL_JAVA_AGENT_VERSION=2.9.0
RUN mkdir -p /otel \
  && curl -fsSL \
  "https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/download/v${OTEL_JAVA_AGENT_VERSION}/opentelemetry-javaagent.jar" \
  -o /otel/opentelemetry-javaagent.jar

ENV LEDGER_CORE_GRPC_PORT=50052
EXPOSE 50052

# Default = Core. Outbox overrides command in Compose.
CMD ["clojure", "-M:core"]
