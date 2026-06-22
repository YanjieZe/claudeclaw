// ---------------------------------------------------------------------------
// Lark progress card (direct HTTP)
//
// Long tasks give no feedback on Lark (plain text only arrives at the end). This
// renders a *milestone progress card* — NOT token streaming (that looked choppy).
//
//   1. mint a tenant_access_token from appId + appSecret (cached ~2h)
//   2. the card is DEFERRED: it's only created once the task proves "long" — i.e. a
//      tool runs, or DEFER_MS elapses. Quick replies finish first and stay plain text.
//   3. while running, the card shows a step checklist (✓ done / ⏳ current) updated on
//      tool events; token text is NOT streamed into it.
//   4. finish() settles the card to the final answer; if no card was ever created
//      (quick reply), finish() returns false so the caller sends a plain-text reply.
//
// Self-contained so the main channel (lark.ts) only needs a tiny edit.
// ---------------------------------------------------------------------------

export interface LarkStreamConfig {
  appId: string;
  appSecret: string;
  apiBase: string; // e.g. https://open.larksuite.com
}

export interface CardStreamer {
  onChunk: (text: string) => void;
  onToolEvent: (line: string) => void;
  /** Settle the card with the final answer. Returns true if rendered in a card, false if no card
   *  was created (quick reply) and the caller should send a plain-text message instead. */
  finish: (finalText: string) => Promise<boolean>;
  /** Settle the card with an error. Returns true if rendered in a card, false otherwise. */
  fail: (message: string) => Promise<boolean>;
}

const PATCH_THROTTLE_MS = 300;
const DEFER_MS = 800; // only show the card once a task has run this long without finishing
const STATUS_WORKING = "⏳ 处理中…";
const STATUS_DONE = "✅ 完成 · SomaClaw";
const STATUS_ERROR = "❌ 出错";
const MAX_STEPS = 12;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// --- tenant_access_token cache (module-level, shared across replies) ---

let tokenCache: { token: string; expiresAt: number } | null = null;

async function getTenantToken(cfg: LarkStreamConfig): Promise<string | null> {
  if (tokenCache && Date.now() < tokenCache.expiresAt) return tokenCache.token;
  try {
    const res = await fetch(`${cfg.apiBase}/open-apis/auth/v3/tenant_access_token/internal`, {
      method: "POST",
      headers: { "Content-Type": "application/json; charset=utf-8" },
      body: JSON.stringify({ app_id: cfg.appId, app_secret: cfg.appSecret }),
    });
    const j = (await res.json()) as { code?: number; msg?: string; tenant_access_token?: string; expire?: number };
    if (j.code === 0 && j.tenant_access_token) {
      tokenCache = { token: j.tenant_access_token, expiresAt: Date.now() + ((j.expire ?? 7200) - 60) * 1000 };
      return j.tenant_access_token;
    }
    console.error(`[Lark] tenant token mint failed: code=${j.code} msg=${j.msg}`);
    return null;
  } catch (err) {
    console.error(`[Lark] tenant token mint error: ${err instanceof Error ? err.message : err}`);
    return null;
  }
}

const TOKEN_INVALID_CODES = new Set([99991661, 99991663, 99991664, 99991668]);

async function larkHttp(
  cfg: LarkStreamConfig,
  method: string,
  path: string,
  body?: unknown,
  query?: Record<string, string>,
): Promise<{ code?: number; msg?: string; data?: any } | null> {
  const qs = query ? "?" + new URLSearchParams(query).toString() : "";
  const url = `${cfg.apiBase}${path}${qs}`;
  const call = async (token: string) => {
    try {
      const res = await fetch(url, {
        method,
        headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json; charset=utf-8" },
        body: body ? JSON.stringify(body) : undefined,
      });
      return (await res.json()) as { code?: number; msg?: string; data?: any };
    } catch (err) {
      // Transient network failures (ECONNRESET, proxy drops, timeouts) must never crash the daemon.
      // Honor the `| null` contract — a dropped streaming-card patch is non-fatal and simply retries later.
      console.error(`[Lark] http ${method} ${path} failed: ${err instanceof Error ? err.message : err}`);
      return null;
    }
  };
  let token = await getTenantToken(cfg);
  if (!token) return null;
  let j = await call(token);
  if (j && j.code !== undefined && TOKEN_INVALID_CODES.has(j.code)) {
    tokenCache = null;
    token = await getTenantToken(cfg);
    if (token) j = await call(token);
  }
  return j;
}

// --- card rendering ---

function buildCard(body: string, status: string): unknown {
  return {
    config: { wide_screen_mode: true, update_multi: true },
    header: { template: "blue", title: { tag: "plain_text", content: "🦾 SomaClaw" } },
    elements: [
      { tag: "div", text: { tag: "lark_md", content: body || "…" } },
      { tag: "hr" },
      { tag: "note", elements: [{ tag: "lark_md", content: status }] },
    ],
  };
}

/**
 * Create a deferred progress-card streamer for one reply. The card is NOT sent up front; it appears
 * only once the task runs a tool or exceeds DEFER_MS. Quick replies never spawn a card (finish→false).
 */
export function createCardStreamer(cfg: LarkStreamConfig, chatId: string, opts: { showSteps?: boolean } = {}): CardStreamer {
  const showSteps = opts.showSteps ?? false; // only the owner sees tool-step detail
  const steps: string[] = [];
  let writing = false;
  let finalText = "";
  let messageId: string | null = null;
  let creating: Promise<void> | null = null;
  let closed = false;
  let inFlight = false;
  let lastPatchAt = 0;
  let pending: ReturnType<typeof setTimeout> | null = null;

  const deferTimer = setTimeout(() => { ensureCard().catch(() => {}); }, DEFER_MS);

  function progressBody(): string {
    if (!showSteps || steps.length === 0) return writing ? "✍️ 正在整理回复…" : "⏳ 处理中…";
    const toolsDone = writing ? steps.length : Math.max(0, steps.length - 1);
    const lines = steps.map((s, i) => (i < toolsDone ? "✓ " : "⏳ ") + s);
    if (writing) lines.push("✍️ 正在整理回复…");
    return lines.join("\n");
  }

  async function patch(body: string, status: string): Promise<void> {
    if (!messageId || inFlight) return;
    inFlight = true;
    lastPatchAt = Date.now();
    try {
      await larkHttp(cfg, "PATCH", `/open-apis/im/v1/messages/${messageId}`, {
        content: JSON.stringify(buildCard(body, status)),
      });
    } finally {
      inFlight = false;
    }
  }

  async function ensureCard(): Promise<void> {
    if (messageId || closed) return;
    if (creating) return creating;
    creating = (async () => {
      const send = await larkHttp(
        cfg,
        "POST",
        "/open-apis/im/v1/messages",
        { receive_id: chatId, msg_type: "interactive", content: JSON.stringify(buildCard(progressBody(), STATUS_WORKING)) },
        { receive_id_type: "chat_id" },
      );
      messageId = send?.data?.message_id ?? null;
    })();
    await creating;
    if (messageId && !closed) await patch(progressBody(), STATUS_WORKING);
  }

  function schedule(): void {
    if (closed || pending || !messageId) return;
    const wait = Math.max(0, PATCH_THROTTLE_MS - (Date.now() - lastPatchAt));
    pending = setTimeout(() => {
      pending = null;
      patch(progressBody(), STATUS_WORKING).catch(() => {});
    }, wait);
  }

  async function settle(body: string, status: string): Promise<boolean> {
    closed = true;
    clearTimeout(deferTimer);
    if (pending) { clearTimeout(pending); pending = null; }
    if (creating) { try { await creating; } catch { /* ignore */ } }
    if (!messageId) return false; // no card was ever created — caller sends plain text
    for (let i = 0; i < 40 && inFlight; i++) await sleep(25);
    await patch(body, status);
    return true;
  }

  return {
    onChunk(delta: string) {
      finalText += delta;
      if (!writing) writing = true;
      schedule(); // only patches if a card already exists
    },
    onToolEvent(line: string) {
      const m = line.trim();
      // Runner prefixes tool *calls* with "●"; treat those as milestones (skip "⎿" result lines).
      if (!m.startsWith("●")) return;
      // Only retain step text for the owner — never expose the owner's tool activity to others.
      if (showSteps) {
        const step = m.replace(/^●\s*/, "").slice(0, 80);
        if (step) {
          steps.push(step);
          while (steps.length > MAX_STEPS) steps.shift();
        }
      }
      ensureCard().catch(() => {}); // a tool means real work → materialize the card (generic for non-owners)
      schedule();
    },
    async finish(text: string): Promise<boolean> {
      if (text.trim()) finalText = text;
      return settle(finalText || "(empty response)", STATUS_DONE);
    },
    async fail(message: string): Promise<boolean> {
      const body = finalText ? `${finalText}\n\n⚠️ ${message}` : `⚠️ ${message}`;
      return settle(body, STATUS_ERROR);
    },
  };
}
