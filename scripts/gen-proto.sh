#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

LEDGER_APP="$ROOT/apps/ledger"
GEN_JAVA="$LEDGER_APP/target/generated-java"
GEN_CLASSES="$LEDGER_APP/target/classes"

# Pin protoc to a release whose Java gencode version matches protobuf-java on
# Maven Central. Homebrew's rolling `protobuf` can stamp a newer gencode
# (e.g. 4.35.1) than Central has published yet, which then throws
# RuntimeVersion$ProtobufRuntimeVersionException at class load.
PROTOC_VERSION="35.0"
PROTOC_DIR="$ROOT/tools/protoc-${PROTOC_VERSION}"
PROTOC_BIN="$PROTOC_DIR/bin/protoc"

if ! command -v protoc-gen-grpc-java >/dev/null 2>&1; then
  echo "error: protoc-gen-grpc-java not found." >&2
  echo "  brew install protobuf protoc-gen-grpc-java" >&2
  echo "apps/ledger's gRPC server won't compile until these stubs exist." >&2
  exit 1
fi

ensure_pinned_protoc() {
  if [[ -x "$PROTOC_BIN" ]]; then
    return 0
  fi

  local os arch zip_name url tmp
  case "$(uname -s)" in
    Darwin) os="osx" ;;
    Linux) os="linux" ;;
    *)
      echo "error: unsupported OS for pinned protoc download: $(uname -s)" >&2
      exit 1
      ;;
  esac
  case "$(uname -m)" in
    arm64|aarch64) arch="aarch_64" ;;
    x86_64|amd64) arch="x86_64" ;;
    *)
      echo "error: unsupported arch for pinned protoc download: $(uname -m)" >&2
      exit 1
      ;;
  esac

  zip_name="protoc-${PROTOC_VERSION}-${os}-${arch}.zip"
  url="https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/${zip_name}"
  tmp="$(mktemp -d)"
  echo "Fetching pinned protoc ${PROTOC_VERSION} from ${url}"
  curl -fsSL -o "$tmp/${zip_name}" "$url"
  mkdir -p "$PROTOC_DIR"
  unzip -qo "$tmp/${zip_name}" -d "$PROTOC_DIR"
  rm -rf "$tmp"
  chmod +x "$PROTOC_BIN"
}

ensure_pinned_protoc

rm -rf "$GEN_JAVA" "$GEN_CLASSES"
mkdir -p "$GEN_JAVA" "$GEN_CLASSES"

"$PROTOC_BIN" -I=proto \
  --java_out="$GEN_JAVA" \
  --grpc-java_out="$GEN_JAVA" \
  --plugin=protoc-gen-grpc-java="$(command -v protoc-gen-grpc-java)" \
  proto/ledger/v1/core.proto

echo "Generated Java gRPC stubs under $GEN_JAVA (protoc ${PROTOC_VERSION})"

CLASSPATH="$(cd "$LEDGER_APP" && clojure -Spath)"

# shellcheck disable=SC2046
javac -cp "$CLASSPATH" -d "$GEN_CLASSES" $(find "$GEN_JAVA" -name '*.java')

echo "Compiled stubs into $GEN_CLASSES"
