#!/usr/bin/env node
import { createRequire } from "module";
import { dirname, join } from "path";
import { fileURLToPath } from "url";
import { readFileSync } from "fs";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const require = createRequire(join(root, "apps/gateway/package.json"));
const grpc = require("@grpc/grpc-js");
const protoLoader = require("@grpc/proto-loader");

const PROTO = join(root, "proto", "ledger", "v1", "core.proto");
const url = process.env.LEDGER_CORE_GRPC_URL || "localhost:50052";

const def = protoLoader.loadSync(PROTO, {
  keepCase: false,
  longs: Number,
  enums: String,
  defaults: true,
  oneofs: true,
  includeDirs: [join(root, "proto")],
});
const pkg = grpc.loadPackageDefinition(def).ledger.v1;
const client = new pkg.LedgerCore(url, grpc.credentials.createInsecure());

function unary(method, request) {
  return new Promise((resolve, reject) => {
    client[method](request, (err, res) => (err ? reject(err) : resolve(res)));
  });
}

function flag(argv, name) {
  const i = argv.indexOf(name);
  return i >= 0 ? argv[i + 1] : undefined;
}

function loadJson(argv) {
  const inline = flag(argv, "--json");
  if (inline) return JSON.parse(inline);
  const file = flag(argv, "--file");
  if (file) return JSON.parse(readFileSync(file, "utf8"));
  throw new Error("pass --json '{\"...\":...}' or --file path");
}

/** CLI uses snake_case JSON (same as old HTTP bodies); map to camelCase for proto-loader. */
function snakeToCamelKey(k) {
  return k.replace(/_([a-z])/g, (_, c) => c.toUpperCase());
}
function snakeToCamel(obj) {
  if (Array.isArray(obj)) return obj.map(snakeToCamel);
  if (obj && typeof obj === "object") {
    return Object.fromEntries(
      Object.entries(obj).map(([k, v]) => [
        snakeToCamelKey(k),
        snakeToCamel(v),
      ]),
    );
  }
  return obj;
}

const commands = {
  seed: (body) => unary("seed", snakeToCamel(body)),
  "apply-auth": (body) => unary("applyAuth", snakeToCamel(body)),
  "apply-clear": (body) => unary("applyClear", snakeToCamel(body)),
  "apply-settle": (body) => unary("applySettle", snakeToCamel(body)),
  "apply-expire": (body) => unary("applyExpire", snakeToCamel(body)),
  "close-statement": (body) => unary("closeStatement", snakeToCamel(body)),
};

async function main() {
  const argv = process.argv.slice(2);
  const cmd = argv[0];
  if (!cmd || !commands[cmd]) {
    console.error(
      "usage: node scripts/core-grpc.mjs <seed|apply-auth|apply-clear|apply-settle|apply-expire|close-statement> --json '...'",
    );
    process.exit(2);
  }
  try {
    const res = await commands[cmd](loadJson(argv));
    process.stdout.write(`${JSON.stringify(res, null, 0)}\n`);
  } catch (e) {
    console.error(e.details || e.message || e);
    process.exit(1);
  } finally {
    client.close();
  }
}

main();
