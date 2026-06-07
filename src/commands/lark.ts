import { ensureProjectClaudeMd, runUserMessage } from "../runner";
import { getSettings, loadSettings } from "../config";
import { extractErrorDetail } from "../messaging";
import { isAllowed } from "../allowlist";

// ---------------------------------------------------------------------------
// Lark / Feishu channel
//
// Unlike Telegram/Discord/Slack, this channel does NOT speak the platform's
// websocket/HTTP API directly. Instead it shells out to the external `lark-cli`
// (which the user installs and authenticates separately):
//
//   - Inbound:  `lark-cli event consume im.message.receive_v1` streams incoming
//               messages as NDJSON on stdout. lark-cli handles the hard parts
//               (Feishu long-connection, heartbeat, reconnect, decoding `.content`
//               to plain text with @mentions resolved).
//   - Outbound: `lark-cli im +messages-send --chat-id <oc_...> --text <...>`.
//
// The consume subprocess is designed to run under an AI agent: it emits a stderr
// ready marker, treats stdin EOF as a graceful shutdown, and exits cleanly on
// SIGTERM. We keep its stdin open so it stays alive, and stop it by closing stdin
// (never SIGKILL — that leaks server-side event subscriptions).
// ---------------------------------------------------------------------------

const EVENT_KEY = "im.message.receive_v1";
const MAX_MESSAGE_LEN = 4000; // chunk long replies; Lark text supports more but this is safe

// Fields produced by `im.message.receive_v1` (flat schema — fields at top level).
// `.content` is pre-rendered to human-readable text by lark-cli for all message
// types except `interactive` (cards), which carry raw JSON.
interface LarkMessageEvent {
  chat_id?: string;       // oc_...
  sender_id?: string;     // ou_... (open_id only; no display name in the payload)
  message_id?: string;    // om_...
  chat_type?: string;     // "p2p" | "group"
  message_type?: string;  // "text" | "post" | "image" | "interactive" | ...
  content?: string;
}

// --- State ---

let consumerProc: ReturnType<typeof Bun.spawn> | null = null;
let running = false;
let larkDebug = false;
let restartTimer: ReturnType<typeof setTimeout> | null = null;

// Dedup: lark-cli can occasionally redeliver an event after a reconnect.
const recentlyProcessed = new Map<string, number>();
const DEDUP_TTL_MS = 60_000;

function isDuplicate(messageId: string): boolean {
  const now = Date.now();
  for (const [k, t] of recentlyProcessed) {
    if (now - t > DEDUP_TTL_MS) recentlyProcessed.delete(k);
  }
  if (recentlyProcessed.has(messageId)) return true;
  recentlyProcessed.set(messageId, now);
  return false;
}

function debugLog(message: string): void {
  if (!larkDebug) return;
  console.log(`[Lark][debug] ${message}`);
}

function identity(): "bot" | "user" {
  return getSettings().lark.identity;
}

/**
 * Per-chat session key. Prefixed with "lark:" so Lark conversations get isolated
 * sessions that never collide with Discord/Slack thread keys in sessions.json.
 */
export function larkSessionId(chatId: string): string {
  return `lark:${chatId}`;
}

// --- Reaction directive extraction (verbatim shared shape with the other channels) ---

export function extractReactionDirective(text: string): { cleanedText: string; reactionEmoji: string | null } {
  let reactionEmoji: string | null = null;
  const cleanedText = text
    .replace(/\[react:([^\]\r\n]+)\]/gi, (_match, raw) => {
      const candidate = String(raw).trim();
      if (!reactionEmoji && candidate) reactionEmoji = candidate;
      return "";
    })
    .replace(/[ \t]+\n/g, "\n")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
  return { cleanedText, reactionEmoji };
}

// --- lark-cli invocation ---

async function larkCli(args: string[]): Promise<{ ok: boolean; stdout: string; stderr: string; code: number }> {
  const proc = Bun.spawn(["lark-cli", ...args], {
    stdin: "ignore",
    stdout: "pipe",
    stderr: "pipe",
    env: { ...process.env },
  });
  const [stdout, stderr] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
  ]);
  const code = await proc.exited;
  if (code !== 0) {
    console.error(`[Lark] lark-cli ${args.slice(0, 2).join(" ")} failed (exit ${code}): ${stderr.trim().slice(0, 200)}`);
  }
  return { ok: code === 0, stdout, stderr, code };
}

// --- Sending ---

async function sendToTarget(target: { chatId?: string; userId?: string }, text: string): Promise<void> {
  const normalized = text.replace(/\[react:[^\]\r\n]+\]/gi, "").trim();
  if (!normalized) return;

  const idFlag = target.chatId ? ["--chat-id", target.chatId] : ["--user-id", target.userId!];
  for (let i = 0; i < normalized.length; i += MAX_MESSAGE_LEN) {
    const chunk = normalized.slice(i, i + MAX_MESSAGE_LEN);
    await larkCli(["im", "+messages-send", ...idFlag, "--text", chunk, "--as", identity()]);
  }
}

async function sendMessage(chatId: string, text: string): Promise<void> {
  await sendToTarget({ chatId }, text);
}

/** Used by the daemon to forward heartbeat/job output to allowlisted users (DM). */
export async function sendMessageToUser(userId: string, text: string): Promise<void> {
  await sendToTarget({ userId }, text);
}

// --- Message handler ---

async function handleEvent(event: LarkMessageEvent): Promise<void> {
  const config = getSettings().lark;
  const senderId = event.sender_id;
  const chatId = event.chat_id;
  if (!senderId || !chatId) return;

  // Cards carry raw JSON rather than text; skip for now.
  if (event.message_type === "interactive") return;
  const content = (event.content ?? "").trim();
  if (!content) return;

  // Authorization (fail-closed: empty allowlist blocks everyone).
  if (!isAllowed(senderId, config.allowedUserIds)) {
    debugLog(`Unauthorized sender ${senderId} in ${chatId}`);
    if (event.chat_type === "p2p") {
      await sendMessage(chatId, "Unauthorized.").catch(() => {});
    }
    return;
  }

  // Optional group filter — when listenChats is set, only respond in those groups.
  if (event.chat_type === "group" && config.listenChats.length > 0 && !config.listenChats.includes(chatId)) {
    debugLog(`Skipping group ${chatId} (not in listenChats)`);
    return;
  }

  if (event.message_id && isDuplicate(event.message_id)) {
    debugLog(`Skipping duplicate message ${event.message_id}`);
    return;
  }

  const chatType = event.chat_type ?? "p2p";
  console.log(
    `[${new Date().toLocaleTimeString()}] Lark ${senderId} (${chatType}): "${content.slice(0, 60)}${content.length > 60 ? "..." : ""}"`,
  );

  // Per-chat session isolation, prefixed to avoid colliding with Discord/Slack thread keys.
  const sessionThreadId = larkSessionId(chatId);
  const prompt = [`[Lark from ${senderId} in ${chatType} ${chatId}]`, `Message: ${content}`].join("\n");

  let result;
  try {
    result = await runUserMessage("lark", prompt, sessionThreadId);
  } catch (err) {
    const errMsg = err instanceof Error ? err.message : String(err);
    console.error(`[Lark] runUserMessage error: ${errMsg}`);
    await sendMessage(chatId, `Error: ${errMsg}`).catch(() => {});
    return;
  }

  if (result.exitCode !== 0) {
    await sendMessage(chatId, `Error (exit ${result.exitCode}): ${extractErrorDetail(result) || "Unknown error"}`);
    return;
  }

  const { cleanedText } = extractReactionDirective(result.stdout || "");
  if (cleanedText.trim()) {
    await sendMessage(chatId, cleanedText);
  }
}

// --- NDJSON line pump ---

async function pumpLines(
  stream: ReadableStream<Uint8Array>,
  onLine: (line: string) => void,
): Promise<void> {
  const reader = stream.getReader();
  const decoder = new TextDecoder();
  let buf = "";
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    buf += decoder.decode(value, { stream: true });
    let idx: number;
    while ((idx = buf.indexOf("\n")) >= 0) {
      const line = buf.slice(0, idx).trim();
      buf = buf.slice(idx + 1);
      if (line) onLine(line);
    }
  }
  const tail = buf.trim();
  if (tail) onLine(tail);
}

// --- Consumer lifecycle ---

function startConsumer(): void {
  if (!running) return;

  const proc = Bun.spawn(["lark-cli", "event", "consume", EVENT_KEY, "--as", identity()], {
    // Keep stdin open: lark-cli treats stdin EOF as a graceful-exit signal.
    stdin: "pipe",
    stdout: "pipe",
    stderr: "pipe",
    env: { ...process.env },
  });
  consumerProc = proc;

  pumpLines(proc.stdout as ReadableStream<Uint8Array>, (line) => {
    let event: LarkMessageEvent;
    try {
      event = JSON.parse(line) as LarkMessageEvent;
    } catch {
      debugLog(`Non-JSON stdout line: ${line.slice(0, 120)}`);
      return;
    }
    handleEvent(event).catch((err) => {
      console.error(`[Lark] handleEvent error: ${err instanceof Error ? err.message : err}`);
    });
  }).catch((err) => debugLog(`stdout pump ended: ${err instanceof Error ? err.message : err}`));

  pumpLines(proc.stderr as ReadableStream<Uint8Array>, (line) => {
    if (line.includes("ready event_key=")) {
      console.log("[Lark] Event consumer ready");
    } else {
      debugLog(`stderr: ${line}`);
    }
  }).catch(() => {});

  proc.exited.then((code) => {
    if (consumerProc === proc) consumerProc = null;
    if (!running) return;
    console.log(`[Lark] Event consumer exited (code ${code}), reconnecting...`);
    scheduleRestart();
  });
}

function scheduleRestart(): void {
  if (!running) return;
  if (restartTimer) clearTimeout(restartTimer);
  const delay = 3000 + Math.random() * 4000;
  restartTimer = setTimeout(() => {
    if (running) startConsumer();
  }, delay);
}

// --- Exports / lifecycle ---

export function stopLark(): void {
  running = false;
  if (restartTimer) {
    clearTimeout(restartTimer);
    restartTimer = null;
  }
  if (consumerProc) {
    // Graceful shutdown: close stdin first (lark-cli unsubscribes server-side),
    // then SIGTERM as a fallback. Never SIGKILL — it leaks event subscriptions.
    try {
      const stdin = consumerProc.stdin;
      if (stdin && typeof stdin !== "number") stdin.end();
    } catch {
      // best-effort
    }
    try {
      consumerProc.kill("SIGTERM");
    } catch {
      // best-effort
    }
    consumerProc = null;
  }
}

export function startLark(debug = false): void {
  larkDebug = debug;
  const config = getSettings().lark;

  if (consumerProc) stopLark();

  if (!Bun.which("lark-cli")) {
    console.error("[Lark] `lark-cli` not found on PATH. Install it and run `lark-cli doctor` before enabling the Lark channel.");
    return;
  }

  running = true;
  console.log("Lark bot started (lark-cli event stream)");
  console.log(`  Identity: ${config.identity}`);
  console.log(`  Allowed users: ${config.allowedUserIds.length === 0 ? "none (fail-closed)" : config.allowedUserIds.join(", ")}`);
  if (config.listenChats.length > 0) {
    console.log(`  Listen chats: ${config.listenChats.join(", ")}`);
  }
  if (larkDebug) console.log("  Debug: enabled");

  ensureProjectClaudeMd()
    .then(() => startConsumer())
    .catch((err) => console.error(`[Lark] Fatal: ${err instanceof Error ? err.message : err}`));
}

process.on("SIGTERM", () => stopLark());
process.on("SIGINT", () => stopLark());

/** Standalone entry point (bun run src/index.ts lark) */
export async function lark(): Promise<void> {
  larkDebug = true; // Enable debug for standalone mode
  await loadSettings();
  await ensureProjectClaudeMd();
  const config = getSettings().lark;

  if (!Bun.which("lark-cli")) {
    console.error("`lark-cli` not found on PATH. Install it and run `lark-cli doctor` first.");
    process.exit(1);
  }
  if (config.allowedUserIds.length === 0) {
    console.error("lark.allowedUserIds is empty (fail-closed). Add your Lark open_id to .claude/claudeclaw/settings.json.");
    process.exit(1);
  }

  console.log("Lark bot started (lark-cli event stream, standalone)");
  running = true;
  startConsumer();
  // Keep process alive
  await new Promise(() => {});
}
