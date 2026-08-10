#!/usr/bin/env bash
set -euo pipefail
mkdir -p tools
VER=2.9.0  # pin a known release
URL="https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/download/v${VER}/opentelemetry-javaagent.jar"
curl -fsSL -o tools/opentelemetry-javaagent.jar "$URL"
