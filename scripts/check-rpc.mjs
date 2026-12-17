#!/usr/bin/env node
// Check that an Ethereum or Base RPC provider can do what the EVM watcher needs,
// before you deploy the watcher with it.
//
// Usage (from the repo root; Node 22+, no npm install needed):
//
//   read -rs ETH_RPC_URL && export ETH_RPC_URL
//   node scripts/check-rpc.mjs eth
//
//   read -rs BSE_RPC_URL && export BSE_RPC_URL
//   node scripts/check-rpc.mjs bse --config config.testent.json
//
// `read -rs` keeps the URL (and the API key in it) out of shell history and off
// the screen. If you already have a .env, `node --env-file=.env scripts/check-rpc.mjs eth`
// works too.
//
// Arguments:
//   <network>          eth or bse: the network id in the watcher config.
//   --config <path>    Watcher config file. Default: $WATCHER_CONFIG, else config.mainnet.json.
//   --chain-id <n>     Expected chain id. Default: 1 / 8453 (eth / bse) for a mainnet
//                      config, 11155111 / 84532 if the config file name contains "test".
//
// Environment (same names as the watcher):
//   <ID>_RPC_URL       HTTP RPC URL, e.g. ETH_RPC_URL. Required.
//   <ID>_WS_RPC_URL    WebSocket URL. Optional; if unset it is derived from <ID>_RPC_URL
//                      exactly as EVMWatcher.getWebsocketUrl() does.
//
// What it checks, and why the watcher needs it:
//   - eth_blockNumber / eth_chainId: the URL points at the chain the config expects.
//   - eth_getCode at the portal address: the config's portal exists on this chain.
//   - eth_getLogs over 10, 100 and max_block_range blocks: catch-up queries portal
//     logs in max_block_range windows. A provider with a lower cap makes the watcher
//     bisect every window, multiplying calls.
//   - eth_getStorageAt / eth_getCode at past blocks: the spend policy reads the
//     portal's EIP-1967 implementation at each message's block, including old blocks
//     during catch-up (needs archive state).
//   - WebSocket eth_subscribe (newHeads and portal logs) and eth_blockNumber over the
//     socket: live indexing and the keepalive run over the WebSocket.
//
// Prints one PASS/FAIL line per check and exits 1 if any check failed. URLs and
// API keys are redacted in all output.

import { readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const REPO_ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const EIP1967_IMPL_SLOT = "0x360894a13ba1a3210667c828492db98dca3e2076cc3735a920a3ca505d382bbc";
const CHAIN_IDS = {
  eth: { mainnet: 1, testnet: 11155111 },
  bse: { mainnet: 8453, testnet: 84532 },
};
const WS_SECONDS = 20;
const ARCHIVE_DEPTH = 100_000;
const HTTP_TIMEOUT_MS = 30_000;

function usage(message) {
  if (message) console.error(`error: ${message}`);
  console.error("usage: node scripts/check-rpc.mjs <eth|bse> [--config <path>] [--chain-id <n>]");
  process.exit(2);
}

// ---- arguments and config ----

let networkId;
let configArg = process.env.WATCHER_CONFIG;
let chainIdArg;
const argv = process.argv.slice(2);
for (let i = 0; i < argv.length; i++) {
  const arg = argv[i];
  if (arg === "-h" || arg === "--help") usage();
  else if (arg === "--config") configArg = argv[++i] ?? usage("--config needs a path");
  else if (arg.startsWith("--config=")) configArg = arg.slice("--config=".length);
  else if (arg === "--chain-id") chainIdArg = argv[++i] ?? usage("--chain-id needs a number");
  else if (arg.startsWith("--chain-id=")) chainIdArg = arg.slice("--chain-id=".length);
  else if (arg.startsWith("-")) usage(`unknown option ${arg}`);
  else if (networkId === undefined) networkId = arg.toLowerCase();
  else usage(`unexpected argument ${arg}`);
}
if (!networkId) usage("missing network id (eth or bse)");

const configPath = configArg
  ? path.resolve(configArg)
  : path.join(REPO_ROOT, "config.mainnet.json");
let config;
try {
  config = JSON.parse(readFileSync(configPath, "utf8"));
} catch (e) {
  usage(`could not read config ${configPath}: ${e.message}`);
}
const network = (config.networks ?? []).find((n) => n.id === networkId);
if (!network) usage(`network '${networkId}' not found in ${configPath}`);
if (network.type !== "evm") usage(`network '${networkId}' is not an EVM network`);

const portal = network.portal_address;
const maxBlockRange = network.max_block_range ?? 1000; // EVMWatcher's default
const isTestnet = /test/i.test(path.basename(configPath));
let expectedChainId;
if (chainIdArg !== undefined) {
  expectedChainId = Number(chainIdArg);
  if (!Number.isInteger(expectedChainId)) usage(`--chain-id must be an integer, got ${chainIdArg}`);
} else {
  expectedChainId = CHAIN_IDS[networkId]?.[isTestnet ? "testnet" : "mainnet"];
}

const envPrefix = networkId.toUpperCase();
const httpUrl = process.env[`${envPrefix}_RPC_URL`];
const wsEnvUrl = process.env[`${envPrefix}_WS_RPC_URL`] || undefined;
if (!httpUrl) usage(`set ${envPrefix}_RPC_URL (e.g. read -rs ${envPrefix}_RPC_URL && export ${envPrefix}_RPC_URL)`);

// Same derivation as EVMWatcher.getWebsocketUrl().
function getWebsocketUrl() {
  if (wsEnvUrl) return wsEnvUrl;
  let url = httpUrl;
  if (url.startsWith("https://")) url = "wss://" + url.slice("https://".length);
  else if (url.startsWith("http://")) url = "ws://" + url.slice("http://".length);
  // Infura requires /ws/ in the path: ...infura.io/ws/v3/<key>
  if (url.includes("infura.io") && !url.includes("/ws/")) url = url.replace(".infura.io/", ".infura.io/ws/");
  return url;
}
const wsUrl = getWebsocketUrl();

// ---- redaction ----

// Keeps scheme and host, hides credentials, path keys and query values.
function safeUrl(url) {
  try {
    const u = new URL(url);
    const p = u.pathname.split("/").map((seg) => (seg.length >= 16 ? "[redacted]" : seg)).join("/");
    return `${u.protocol}//${u.host}${p === "/" ? "" : p}${u.search ? "?[redacted]" : ""}`;
  } catch {
    return "[redacted url]";
  }
}

function redact(text) {
  let out = String(text);
  for (const secret of [httpUrl, wsEnvUrl, wsUrl]) {
    if (secret) out = out.split(secret).join(safeUrl(secret));
  }
  out = out.replace(/\/v3\/[A-Za-z0-9]+/g, "/v3/[redacted]");
  out = out.replace(/\/v2\/[A-Za-z0-9]+/g, "/v2/[redacted]");
  out = out.replace(/([?&][A-Za-z0-9_-]+=)[^&\s"']+/g, "$1[redacted]");
  out = out.replace(/\/\/[^/\s:@]+:[^/\s@]+@/g, "//[redacted]@");
  // Long opaque tokens (API keys). 0x-prefixed hex (addresses, hashes) is left alone.
  out = out.replace(/\b(?!0x)[A-Za-z0-9_-]{24,}/g, "[redacted]");
  return out.replace(/\s+/g, " ").slice(0, 500);
}

// ---- output ----

const results = [];
function pass(name, detail = "") {
  results.push(true);
  console.log(`PASS  ${name}${detail ? ` - ${detail}` : ""}`);
}
function fail(name, detail = "", hint = "") {
  results.push(false);
  console.log(`FAIL  ${name}${detail ? ` - ${redact(detail)}` : ""}`);
  if (hint) console.log(`      hint: ${hint}`);
}

// ---- HTTP JSON-RPC ----

class RpcError extends Error {}

let rpcId = 0;
async function rpcOnce(method, params) {
  let res;
  try {
    res = await fetch(httpUrl, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: ++rpcId, method, params }),
      signal: AbortSignal.timeout(HTTP_TIMEOUT_MS),
    });
  } catch (e) {
    throw new RpcError(`${e.name}: ${e.cause?.message ?? e.message}`);
  }
  const text = await res.text();
  let body;
  try {
    body = JSON.parse(text);
  } catch {
    body = undefined;
  }
  if (!res.ok) {
    const status = `HTTP ${res.status}${res.statusText ? ` ${res.statusText}` : ""}`;
    const err = new RpcError(`${status}: ${body?.error ? JSON.stringify(body.error) : text}`);
    err.status = res.status;
    throw err;
  }
  if (!body) throw new RpcError(`non-JSON response: ${text}`);
  if (body.error) {
    const err = new RpcError(`${body.error.code ?? ""} ${body.error.message ?? JSON.stringify(body.error)}`.trim());
    err.rpcCode = body.error.code;
    throw err;
  }
  return body.result;
}

// Retries rate limits and 5xx a few times, like the watcher's rpc_with_retry does.
async function rpc(method, params = []) {
  for (let attempt = 0; ; attempt++) {
    try {
      return await rpcOnce(method, params);
    } catch (e) {
      const transient = [408, 429, 500, 502, 503, 504].includes(e.status) || e.rpcCode === 429;
      if (!transient || attempt >= 3) throw e;
      await new Promise((r) => setTimeout(r, 1000 * 2 ** attempt));
    }
  }
}

const isRateLimit = (e) =>
  e.status === 429 || e.rpcCode === 429 || /rate limit|request limit|too many requests/i.test(e.message);
const RATE_LIMIT_HINT =
  "rate-limited by the provider even after retries; this is not a range limit. Rerun later or use a keyed endpoint";

const hex = (n) => "0x" + n.toString(16);
const isEmptyCode = (code) => !code || code === "0x";

// ---- checks ----

console.log(`Checking ${networkId} RPC for the warp.green watcher`);
const relConfig = path.relative(process.cwd(), configPath);
console.log(`  config:      ${relConfig && !relConfig.startsWith("..") ? relConfig : configPath}`);
console.log(`  portal:      ${portal}`);
console.log(`  block range: ${maxBlockRange} (max_block_range)`);
console.log(`  chain id:    ${expectedChainId ?? "(not checked)"}`);
console.log(`  HTTP:        ${safeUrl(httpUrl)}`);
console.log(`  WebSocket:   ${safeUrl(wsUrl)}${wsEnvUrl ? ` (${envPrefix}_WS_RPC_URL)` : " (derived from HTTP URL)"}`);
console.log("");

let head;
try {
  head = parseInt(await rpc("eth_blockNumber"), 16);
  pass("eth_blockNumber", `head ${head}`);
} catch (e) {
  fail("eth_blockNumber", e.message, "the HTTP endpoint is unreachable or rejects requests; later HTTP checks are skipped");
}

if (head !== undefined) {
  try {
    const chainId = parseInt(await rpc("eth_chainId"), 16);
    if (expectedChainId === undefined) pass("eth_chainId", `${chainId} (no expected id for '${networkId}'; pass --chain-id to check)`);
    else if (chainId === expectedChainId) pass("eth_chainId", `${chainId}`);
    else fail("eth_chainId", `got ${chainId}, expected ${expectedChainId}`, "wrong network for this config, or pass --chain-id");
  } catch (e) {
    fail("eth_chainId", e.message);
  }

  try {
    const code = await rpc("eth_getCode", [portal, "latest"]);
    if (isEmptyCode(code)) fail("portal contract", `no code at ${portal}`, "the config's portal_address is not deployed on this chain");
    else pass("portal contract", `code present at ${portal}`);
  } catch (e) {
    fail("portal contract", e.message);
  }

  for (const span of [...new Set([10, 100, maxBlockRange])].sort((a, b) => a - b)) {
    const name = `eth_getLogs over ${span} blocks`;
    try {
      const from = Math.max(0, head - span + 1);
      const logs = await rpc("eth_getLogs", [{ address: portal, fromBlock: hex(from), toBlock: hex(head) }]);
      pass(name, `${logs.length} portal log(s)`);
    } catch (e) {
      fail(
        name,
        e.message,
        isRateLimit(e)
          ? RATE_LIMIT_HINT
          : span >= maxBlockRange
          ? `the watcher queries up to max_block_range=${maxBlockRange} blocks per eth_getLogs call. ` +
              "With a lower provider cap it bisects each window, multiplying calls (and cost); " +
              "use a provider/plan that allows this range"
          : "",
      );
    }
  }

  // The old block must be after the portal was deployed (min_height is before it on
  // mainnet) and deep enough that a pruned node no longer has its state.
  const stateBlocks = [
    ["recent block", Math.max(0, head - 10)],
    [`old block (head-${ARCHIVE_DEPTH}, needs archive state)`, Math.max(network.min_height ?? 0, head - ARCHIVE_DEPTH)],
  ];
  for (const [label, block] of stateBlocks) {
    const name = `state at ${label} ${block}`;
    try {
      const slot = await rpc("eth_getStorageAt", [portal, EIP1967_IMPL_SLOT, hex(block)]);
      const impl = "0x" + slot.slice(-40);
      if (/^0x0+$/.test(impl)) {
        fail(name, `EIP-1967 implementation slot is empty at ${portal}`);
        continue;
      }
      const code = await rpc("eth_getCode", [impl, hex(block)]);
      if (isEmptyCode(code)) fail(name, `no code at implementation ${impl}`);
      else pass(name, `eth_getStorageAt + eth_getCode -> implementation ${impl}`);
    } catch (e) {
      fail(
        name,
        e.message,
        isRateLimit(e)
          ? RATE_LIMIT_HINT
          : "the spend policy reads the portal implementation at each message's block; " +
          "catching up old messages needs historical (archive) state",
      );
    }
  }
}

await new Promise((resolve) => {
  const name = "WebSocket";
  let sock;
  let finished = false;
  let heads = 0;
  let portalLogs = 0;
  const accepted = new Set();
  let wsBlockNumber;

  const finish = (ok, detail, hint) => {
    if (finished) return;
    finished = true;
    clearTimeout(timer);
    if (ok) pass(name, detail);
    else fail(name, detail, hint);
    try {
      sock?.close();
    } catch {}
    resolve();
  };
  const timer = setTimeout(() => {
    const missing = ["newHeads", "logs", "eth_blockNumber"].filter((k) => !accepted.has(k));
    if (missing.length) finish(false, `no response to ${missing.join(", ")} within ${WS_SECONDS}s`);
    else if (heads === 0) finish(false, `subscriptions accepted but no newHeads in ${WS_SECONDS}s`);
    else
      finish(
        true,
        `eth_subscribe newHeads + logs accepted, ${heads} new block(s) and ${portalLogs} portal log(s) in ${WS_SECONDS}s, ` +
          `eth_blockNumber ${wsBlockNumber}`,
      );
  }, WS_SECONDS * 1000);

  try {
    sock = new WebSocket(wsUrl);
  } catch (e) {
    finish(false, `${e.name}: ${e.message}`, `set ${envPrefix}_WS_RPC_URL to the provider's wss:// URL`);
    return;
  }
  sock.onopen = () => {
    sock.send(JSON.stringify({ jsonrpc: "2.0", id: "newHeads", method: "eth_subscribe", params: ["newHeads"] }));
    sock.send(JSON.stringify({ jsonrpc: "2.0", id: "logs", method: "eth_subscribe", params: ["logs", { address: portal }] }));
    sock.send(JSON.stringify({ jsonrpc: "2.0", id: "eth_blockNumber", method: "eth_blockNumber", params: [] }));
  };
  sock.onmessage = (ev) => {
    let msg;
    try {
      msg = JSON.parse(ev.data);
    } catch {
      return;
    }
    if (msg.id !== undefined && msg.id !== null) {
      if (msg.error) {
        finish(false, `${msg.id} rejected: ${JSON.stringify(msg.error)}`, "the watcher needs eth_subscribe over WebSocket");
        return;
      }
      accepted.add(msg.id);
      if (msg.id === "eth_blockNumber") wsBlockNumber = parseInt(msg.result, 16);
    } else if (msg.method === "eth_subscription") {
      if (msg.params?.result?.address) portalLogs++;
      else heads++;
    }
  };
  sock.onerror = (ev) => {
    finish(
      false,
      `connection failed${ev?.message ? `: ${ev.message}` : ""}`,
      `the provider may have no WebSocket endpoint at this URL; set ${envPrefix}_WS_RPC_URL to its wss:// URL`,
    );
  };
  sock.onclose = (ev) => {
    finish(false, `connection closed (code ${ev.code}${ev.reason ? `, ${ev.reason}` : ""})`);
  };
});

const failed = results.filter((ok) => !ok).length;
console.log("");
console.log(
  failed === 0
    ? `SUMMARY: all ${results.length} checks passed for ${networkId}`
    : `SUMMARY: ${failed} of ${results.length} checks FAILED for ${networkId}`,
);
process.exit(failed === 0 ? 0 : 1);
