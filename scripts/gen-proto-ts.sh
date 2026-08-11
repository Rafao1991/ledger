#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

GATEWAY_APP="$ROOT/apps/gateway"
OUT_DIR="$GATEWAY_APP/src/generated"
PROTOC_PLUGIN="$GATEWAY_APP/node_modules/.bin/protoc-gen-ts_proto"

PROTOC_BIN="protoc"
PINNED="$ROOT/tools/protoc-35.0/bin/protoc"
if [ -x "$PINNED" ]; then
  PROTOC_BIN="$PINNED"
fi

if ! command -v "$PROTOC_BIN" >/dev/null 2>&1 && [ "$PROTOC_BIN" = "protoc" ]; then
  echo "error: protoc not found." >&2
  echo "  brew install protobuf" >&2
  exit 1
fi

if [ ! -x "$PROTOC_PLUGIN" ]; then
  echo "error: ts-proto not installed." >&2
  echo "  (cd apps/gateway && npm install)" >&2
  exit 1
fi

rm -rf "$OUT_DIR"
mkdir -p "$OUT_DIR"

"$PROTOC_BIN" -I=proto \
  --plugin="protoc-gen-ts_proto=$PROTOC_PLUGIN" \
  --ts_proto_out="$OUT_DIR" \
  --ts_proto_opt=nestJs=true,outputServices=grpc-js,esModuleInterop=true,forceLong=number \
  proto/ledger/v1/core.proto

echo "Generated TS gRPC stubs under $OUT_DIR"
