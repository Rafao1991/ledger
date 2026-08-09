#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

mkdir -p target/generated

if ! command -v protoc >/dev/null 2>&1; then
  echo "error: protoc not found. Install protobuf and protoc-gen-grpc-java." >&2
  echo "  brew install protobuf" >&2
  echo "Core currently uses HTTP JSON fallback until stubs are generated." >&2
  exit 1
fi

protoc -I=proto \
  --java_out=target/generated \
  --grpc-java_out=target/generated \
  proto/ledger/v1/core.proto

echo "Generated Java gRPC stubs under target/generated"
