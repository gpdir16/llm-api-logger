import {
  appendFile,
  mkdir,
  readdir,
  readFile,
  stat,
  writeFile,
} from "node:fs/promises";
import { createHash } from "node:crypto";
import { dirname, join } from "node:path";

const HOP = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailers",
  "transfer-encoding",
  "upgrade",
  "host",
  "content-length",
  "accept-encoding",
]);

const RESP_SKIP = new Set([
  "connection",
  "keep-alive",
  "transfer-encoding",
  "content-encoding",
  "content-length",
]);

const SECRET = /^(authorization|api-key|x-api-key|x-auth-token|cookie)$/i;
const RESERVED = new Set(["_api", "favicon.ico"]);
const RETRY_INTERVAL_MS = 1000;
const RETRY_MIN = 1;
const RETRY_MAX = 256;
const DEFAULT_RETRY_COUNT = 3;

export type Endpoint = { base_url: string; retry_count: number };
export type Config = {
  port: number;
  log_dir: string;
  endpointsFile: string;
  endpoints: Record<string, Endpoint>;
};

const NAME_RE = /^[A-Za-z0-9._-]+$/;

export type LogRecord = {
  id: string;
  ts: string;
  endpoint: string;
  method: string;
  path: string;
  status: number;
  duration_ms: number;
  request_model: string | null;
  response_model: string | null;
  prompt_tokens: number | null;
  completion_tokens: number | null;
  total_tokens: number | null;
  cached_tokens?: number | null;
  stream: boolean;
  attempt?: number;
  error: string | null;
  request_headers: Record<string, string>;
  request_body: string;
  response_headers: Record<string, string>;
  response_body: string;
  // 세션 연속 판정용: cont_hash = 요청 history의 마지막 assistant 메시지 해시,
  // resp_hash = 이 요청의 응답(assistant 메시지) 해시. 다음 요청의 cont_hash가
  // 이 값과 같으면 같은 대화의 연속 요청이다.
  cont_hash?: string | null;
  resp_hash?: string | null;
  has_msgs?: boolean;
};

type UsageBits = {
  response_model: string | null;
  prompt_tokens: number | null;
  completion_tokens: number | null;
  total_tokens: number | null;
  cached_tokens: number | null;
  error: string | null;
};

// ===== 세션 연속 판정 =====
// OpenAI API는 stateless: 이어지는 요청은 직전 응답(assistant 메시지)을 messages에
// 그대로 담아 보낸다. 따라서 "요청의 마지막 assistant 메시지"가 "직전 응답"과
// 같으면 같은 대화의 연속이다. 본문 전체가 아닌 이 시그니처의 해시만 로그에 남긴다.
function hash12(s: string): string {
  return createHash("sha1").update(s).digest("hex").slice(0, 12);
}

// assistant 메시지를 클라이언트가 재전송하는 형태(content + tool_calls)로 정규화
function assistantSig(m: {
  content?: unknown;
  tool_calls?: unknown;
}): string {
  const c = m?.content;
  // ""와 null은 클라이언트 재전송 시 섞여 바뀌므로 동일하게 취급
  const content =
    c == null || c === "" ? "\u0001" : typeof c === "string" ? c : JSON.stringify(c);
  const calls = Array.isArray(m?.tool_calls)
    ? (m.tool_calls as Array<Record<string, any>>)
        .map((t) => {
          // arguments는 클라이언트가 JSON을 재직렬화(공백 제거)하므로 정규화 후 비교
          const a = t.function?.arguments ?? "";
          let norm = a;
          if (typeof a === "string" && a) {
            try {
              norm = JSON.stringify(JSON.parse(a));
            } catch {
              // JSON이 아니면 원본 그대로
            }
          }
          return `${t.id ?? ""}|${t.function?.name ?? ""}|${norm}`;
        })
        .join("|")
    : "";
  return `${content}\u0000${calls}`;
}

function lastAssistantMsg(msgs: unknown[]): Record<string, any> | null {
  for (let i = msgs.length - 1; i >= 0; i--) {
    const m = msgs[i] as Record<string, any> | null;
    if (m && m.role === "assistant") return m;
  }
  return null;
}

// SSE 응답을 조립해 최종 assistant 메시지(content + tool_calls)로 만든다
function streamAssistantMsg(body: string): Record<string, any> | null {
  let content = "";
  const tc = new Map<number, { id: string; name: string; args: string }>();
  for (const line of body.split(/\r?\n/)) {
    const t = line.trim();
    if (!t.startsWith("data:")) continue;
    const data = t.slice(5).trim();
    if (!data || data === "[DONE]") continue;
    try {
      const delta = (JSON.parse(data) as Record<string, any>)?.choices?.[0]
        ?.delta;
      if (!delta) continue;
      if (typeof delta.content === "string") content += delta.content;
      if (Array.isArray(delta.tool_calls)) {
        for (const c of delta.tool_calls as Array<Record<string, any>>) {
          const idx = typeof c.index === "number" ? c.index : 0;
          const e = tc.get(idx) ?? { id: "", name: "", args: "" };
          if (typeof c.id === "string" && c.id) e.id = c.id;
          if (typeof c.function?.name === "string" && !e.name)
            e.name = c.function.name;
          if (typeof c.function?.arguments === "string")
            e.args += c.function.arguments;
          tc.set(idx, e);
        }
      }
    } catch {
      // SSE 조각이 JSON이 아니면 건너뜀
    }
  }
  const tool_calls = [...tc.entries()]
    .sort((a, b) => a[0] - b[0])
    .map(([, e]) => ({
      id: e.id,
      type: "function",
      function: { name: e.name, arguments: e.args },
    }));
  if (!content && !tool_calls.length) return null;
  return { content, tool_calls: tool_calls.length ? tool_calls : undefined };
}

export function sessionBits(reqBody: string, resBody: string, stream: boolean) {
  let has_msgs = false;
  let cont_hash: string | null = null;
  let resp_hash: string | null = null;
  try {
    const j = JSON.parse(reqBody || "null");
    if (j && Array.isArray(j.messages)) {
      has_msgs = true;
      const m = lastAssistantMsg(j.messages);
      if (m) cont_hash = hash12(assistantSig(m));
    }
  } catch {
    // 요청 본문이 JSON이 아니면 chat 대화가 아님
  }
  try {
    const m = stream
      ? streamAssistantMsg(resBody)
      : (JSON.parse(resBody || "null")?.choices?.[0]?.message ?? null);
    if (m) {
      const sig = assistantSig(m);
      if (sig !== "\u0000") resp_hash = hash12(sig);
    }
  } catch {
    // 응답 파싱 실패 시 연결점 없음
  }
  return { cont_hash, resp_hash, has_msgs };
}

function num(v: unknown): number | null {
  if (typeof v === "number" && Number.isFinite(v)) return v;
  if (typeof v === "string" && v.trim() !== "" && Number.isFinite(Number(v))) {
    return Number(v);
  }
  return null;
}

function usageFrom(
  u: unknown,
): Pick<
  UsageBits,
  "prompt_tokens" | "completion_tokens" | "total_tokens" | "cached_tokens"
> {
  if (!u || typeof u !== "object") {
    return {
      prompt_tokens: null,
      completion_tokens: null,
      total_tokens: null,
      cached_tokens: null,
    };
  }
  const o = u as Record<string, unknown>;
  const prompt_tokens = num(o.prompt_tokens) ?? num(o.input_tokens);
  const completion_tokens = num(o.completion_tokens) ?? num(o.output_tokens);
  const details = (v: unknown) =>
    v && typeof v === "object" ? (v as Record<string, unknown>) : null;
  const promptDetails = details(o.prompt_tokens_details);
  const inputDetails = details(o.input_tokens_details);
  const cached_tokens =
    num(promptDetails?.cached_tokens) ??
    num(inputDetails?.cached_tokens) ??
    num(o.cached_tokens) ??
    num(o.cache_read_input_tokens);
  const total_tokens =
    num(o.total_tokens) ??
    (prompt_tokens != null && completion_tokens != null
      ? prompt_tokens + completion_tokens
      : null);
  return { prompt_tokens, completion_tokens, total_tokens, cached_tokens };
}

function bitsFromJson(j: Record<string, unknown>): UsageBits {
  const nested =
    j.response && typeof j.response === "object"
      ? (j.response as Record<string, unknown>)
      : null;
  const model =
    (typeof j.model === "string" && j.model) ||
    (typeof nested?.model === "string" && nested.model) ||
    null;
  const usage = usageFrom(j.usage ?? nested?.usage);
  let error: string | null = null;
  if (j.error) {
    error =
      typeof j.error === "string"
        ? j.error
        : typeof (j.error as { message?: unknown }).message === "string"
          ? (j.error as { message: string }).message
          : JSON.stringify(j.error);
  }
  return { response_model: model, error, ...usage };
}

export function parseRequestMeta(body: string): {
  request_model: string | null;
  stream: boolean;
} {
  if (!body) return { request_model: null, stream: false };
  try {
    const j = JSON.parse(body);
    return {
      request_model: typeof j.model === "string" ? j.model : null,
      stream: j.stream === true,
    };
  } catch {
    return { request_model: null, stream: false };
  }
}

export function parseResponseMeta(body: string, stream: boolean): UsageBits {
  const empty: UsageBits = {
    response_model: null,
    prompt_tokens: null,
    completion_tokens: null,
    total_tokens: null,
    cached_tokens: null,
    error: null,
  };
  if (!body) return empty;
  if (!stream) {
    try {
      return bitsFromJson(JSON.parse(body));
    } catch {
      return empty;
    }
  }
  let acc = empty;
  for (const line of body.split(/\r?\n/)) {
    const t = line.trim();
    if (!t.startsWith("data:")) continue;
    const data = t.slice(5).trim();
    if (!data || data === "[DONE]") continue;
    try {
      const next = bitsFromJson(JSON.parse(data));
      acc = {
        response_model: next.response_model ?? acc.response_model,
        prompt_tokens: next.prompt_tokens ?? acc.prompt_tokens,
        completion_tokens: next.completion_tokens ?? acc.completion_tokens,
        total_tokens: next.total_tokens ?? acc.total_tokens,
        cached_tokens: next.cached_tokens ?? acc.cached_tokens,
        error: next.error ?? acc.error,
      };
    } catch {
      // SSE 조각이 JSON이 아니면 건너뜀
    }
  }
  return acc;
}

// 시간 단위 파일 버킷 (UTC 기준, 예: 2025-08-29T14). UI에서 사용자 시간대로 변환해 표시.
export function logHour(d = new Date()): string {
  return d.toISOString().slice(0, 13);
}

export function targetUrl(
  baseUrl: string,
  restPath: string,
  search: string,
): string {
  const base = baseUrl.replace(/\/+$/, "");
  let path =
    restPath === "/"
      ? ""
      : restPath.startsWith("/")
        ? restPath
        : `/${restPath}`;
  try {
    const basePath = new URL(base).pathname.replace(/\/+$/, "");
    if (basePath) {
      if (path === basePath) path = "";
      else if (path.startsWith(`${basePath}/`)) path = path.slice(basePath.length);
    }
    const version = basePath.match(/\/(v\d+)$/)?.[1];
    if (version) {
      const prefix = `/${version}`;
      if (path === prefix) path = "";
      else if (path.startsWith(`${prefix}/`)) path = path.slice(prefix.length);
    }
  } catch {
    // base URL 검증은 엔드포인트 저장 시점에 끝난다
  }
  return `${base}${path}${search}`;
}

export function redactHeaders(
  src: Headers | Record<string, string>,
): Record<string, string> {
  const out: Record<string, string> = {};
  const entries = src instanceof Headers ? src.entries() : Object.entries(src);
  for (const [k, v] of entries) {
    if (SECRET.test(k)) {
      const tail = v.length <= 4 ? "" : v.slice(-4);
      out[k] = v.toLowerCase().startsWith("bearer ")
        ? `Bearer ***${tail}`
        : `***${tail}`;
    } else {
      out[k] = v;
    }
  }
  return out;
}

function copyHeaders(src: Headers, skip: Set<string>): Headers {
  const h = new Headers();
  for (const [k, v] of src) {
    if (skip.has(k.toLowerCase())) continue;
    h.append(k, v);
  }
  return h;
}

function concat(chunks: Uint8Array[]): Uint8Array {
  const len = chunks.reduce((n, c) => n + c.byteLength, 0);
  const out = new Uint8Array(len);
  let o = 0;
  for (const c of chunks) {
    out.set(c, o);
    o += c.byteLength;
  }
  return out;
}

async function readStream(
  stream: ReadableStream<Uint8Array>,
): Promise<Uint8Array> {
  const reader = stream.getReader();
  const chunks: Uint8Array[] = [];
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    if (value) chunks.push(value);
  }
  return concat(chunks);
}

function parseRetryCount(v: unknown): number {
  const n =
    typeof v === "number"
      ? v
      : typeof v === "string" && v.trim() !== ""
        ? Number(v)
        : NaN;
  if (!Number.isInteger(n) || n < RETRY_MIN || n > RETRY_MAX) {
    throw new Error(
      `retry_count must be an integer between ${RETRY_MIN} and ${RETRY_MAX}`,
    );
  }
  return n;
}

export function parseEndpointInput(
  name: unknown,
  base_url: unknown,
  retry_count: unknown = DEFAULT_RETRY_COUNT,
): { name: string; base_url: string; retry_count: number } {
  const n = typeof name === "string" ? name.trim() : "";
  const u = typeof base_url === "string" ? base_url.trim() : "";
  if (!NAME_RE.test(n) || RESERVED.has(n))
    throw new Error(`invalid endpoint name: ${n}`);
  let url: URL;
  try {
    url = new URL(u);
  } catch {
    throw new Error("invalid base_url");
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new Error("invalid base_url");
  }
  return { name: n, base_url: u, retry_count: parseRetryCount(retry_count) };
}

async function readEndpointsFile(
  path: string,
): Promise<Record<string, Endpoint>> {
  try {
    const raw = JSON.parse(await readFile(path, "utf8"));
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return {};
    const out: Record<string, Endpoint> = {};
    for (const [name, value] of Object.entries(raw)) {
      if (!value || typeof value !== "object" || Array.isArray(value)) continue;
      const e = value as Record<string, unknown>;
      if (typeof e.base_url !== "string") continue;
      let retry_count = DEFAULT_RETRY_COUNT;
      try {
        retry_count = parseRetryCount(e.retry_count);
      } catch {
        retry_count = DEFAULT_RETRY_COUNT;
      }
      out[name] = { base_url: e.base_url, retry_count };
    }
    return out;
  } catch {
    return {};
  }
}

async function writeEndpointsFile(
  path: string,
  endpoints: Record<string, Endpoint>,
) {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, JSON.stringify(endpoints) + "\n");
}

function metaOf(rec: LogRecord) {
  const {
    request_body: _b,
    response_body: _r,
    request_headers: _h,
    response_headers: _s,
    ...rest
  } = rec;
  // 구버전 기록(세션 해시 없음)은 읽을 때 계산 — 파일 캐시 갱신 시 1회만 비용 발생
  if (
    rest.cont_hash === undefined ||
    rest.resp_hash === undefined ||
    rest.has_msgs === undefined
  ) {
    Object.assign(rest, sessionBits(rec.request_body, rec.response_body, rec.stream));
  }
  if (rest.cached_tokens === undefined) {
    rest.cached_tokens = parseResponseMeta(
      rec.response_body,
      rec.stream,
    ).cached_tokens;
  }
  return rest;
}

let writeChain = Promise.resolve();

function appendLog(logDir: string, rec: LogRecord): Promise<void> {
  const file = join(logDir, `${logHour(new Date(rec.ts))}.jsonl`);
  const line = JSON.stringify(rec) + "\n";
  // ponytail: 전역 쓰기 큐. 파일별 락은 동시 요청이 많아지면.
  writeChain = writeChain
    .then(async () => {
      await mkdir(logDir, { recursive: true });
      await appendFile(file, line);
    })
    .catch((e) => {
      console.error("log write failed", e);
    });
  return writeChain;
}

// 목록 캐시는 메타만 보관 — request/response 본문을 통째로 메모리에 올리는 게 RAM 폭주 원인.
const logCache = new Map<
  string,
  { size: number; mtimeMs: number; metas: ReturnType<typeof metaOf>[] }
>();

type LogMeta = ReturnType<typeof metaOf>;

async function readLogs(logDir: string, hour: string): Promise<LogMeta[]> {
  const file = join(logDir, `${hour}.jsonl`);
  let info;
  try {
    info = await stat(file);
  } catch {
    return [];
  }
  const cached = logCache.get(file);
  if (cached && cached.size === info.size && cached.mtimeMs === info.mtimeMs) {
    return cached.metas;
  }

  const out: LogMeta[] = [];
  for (const line of (await readFile(file, "utf8")).split("\n")) {
    if (!line.trim()) continue;
    try {
      out.push(metaOf(JSON.parse(line) as LogRecord));
    } catch {
      // 깨진 줄은 무시
    }
  }
  logCache.set(file, { size: info.size, mtimeMs: info.mtimeMs, metas: out });
  return out;
}

// 상세 보기용: 본문은 캐시하지 않고 파일에서 직접 찾음.
// 시간 범위 조회: from/to(UTC ISO) 사이 로그를 시간 버킷 파일 단위로 읽어 합침.
// 각 로그에 속한 버킷 hour를 태그해서 상세 조회 시 재사용.
async function readRange(logDir: string, from: string, to: string) {
  const out: (LogMeta & { hour: string })[] = [];
  const fromMs = Date.parse(from);
  const endMs = Date.parse(to);
  if (!Number.isFinite(fromMs) || !Number.isFinite(endMs)) return out;
  const cur = new Date(fromMs);
  cur.setUTCMinutes(0, 0, 0);
  // ponytail: 30일 조회에 양 끝 시간 버킷을 포함하는 상한.
  for (let i = 0; i < 24 * 31 && cur.getTime() <= endMs; i++) {
    const hour = cur.toISOString().slice(0, 13);
    for (const m of await readLogs(logDir, hour)) {
      const t = Date.parse(m.ts);
      if (t >= fromMs && t <= endMs) out.push({ ...m, hour });
    }
    cur.setUTCHours(cur.getUTCHours() + 1);
  }
  return out;
}

async function readFullLog(
  logDir: string,
  hour: string,
  id: string,
): Promise<LogRecord | null> {
  let raw: string;
  try {
    raw = await readFile(join(logDir, `${hour}.jsonl`), "utf8");
  } catch {
    return null;
  }
  for (const line of raw.split("\n")) {
    if (!line.trim()) continue;
    try {
      const rec = JSON.parse(line) as LogRecord;
      if (rec.id === id) return rec;
    } catch {
      // 깨진 줄은 무시
    }
  }
  return null;
}

async function listHours(logDir: string): Promise<string[]> {
  let names: string[] = [];
  try {
    names = await readdir(logDir);
  } catch {
    return [logHour()];
  }
  const hours = names
    .map((n) => n.match(/^(\d{4}-\d{2}-\d{2}T\d{2})\.jsonl$/)?.[1])
    .filter((h): h is string => !!h)
    .sort()
    .reverse();
  const cur = logHour();
  if (!hours.includes(cur)) hours.unshift(cur);
  return hours;
}

async function json(data: unknown, status = 200): Promise<Response> {
  return Response.json(data, { status });
}

async function handleApi(
  req: Request,
  url: URL,
  cfg: Config,
): Promise<Response> {
  const p = url.pathname;
  if (p === "/_api/health") return json({ ok: true });
  if (p === "/_api/endpoints" && req.method === "GET") {
    return json({
      endpoints: Object.entries(cfg.endpoints).map(([name, e]) => ({
        name,
        base_url: e.base_url,
        retry_count: e.retry_count,
      })),
    });
  }
  if (p === "/_api/endpoints" && req.method === "POST") {
    let body: { name?: unknown; base_url?: unknown; retry_count?: unknown };
    try {
      body = await req.json();
    } catch {
      return json({ error: "invalid json" }, 400);
    }
    try {
      const { name, base_url, retry_count } = parseEndpointInput(
        body.name,
        body.base_url,
        body.retry_count,
      );
      cfg.endpoints[name] = { base_url, retry_count };
      await writeEndpointsFile(cfg.endpointsFile, cfg.endpoints);
      return json({ ok: true, name, base_url, retry_count });
    } catch (e) {
      return json({ error: e instanceof Error ? e.message : String(e) }, 400);
    }
  }
  const one = p.match(/^\/_api\/endpoints\/([^/]+)$/);
  if (one && req.method === "PUT") {
    const current = decodeURIComponent(one[1]);
    if (!cfg.endpoints[current]) {
      return json({ error: `unknown endpoint: ${current}` }, 404);
    }
    let body: { name?: unknown; base_url?: unknown; retry_count?: unknown };
    try {
      body = await req.json();
    } catch {
      return json({ error: "invalid json" }, 400);
    }
    try {
      const { name, base_url, retry_count } = parseEndpointInput(
        body.name,
        body.base_url,
        body.retry_count,
      );
      if (name !== current && cfg.endpoints[name]) {
        return json({ error: `endpoint already exists: ${name}` }, 409);
      }
      if (name !== current) {
        delete cfg.endpoints[current];
      }
      cfg.endpoints[name] = { base_url, retry_count };
      await writeEndpointsFile(cfg.endpointsFile, cfg.endpoints);
      return json({ ok: true, name, base_url, retry_count });
    } catch (e) {
      return json({ error: e instanceof Error ? e.message : String(e) }, 400);
    }
  }
  if (one && req.method === "DELETE") {
    const name = decodeURIComponent(one[1]);
    delete cfg.endpoints[name];
    await writeEndpointsFile(cfg.endpointsFile, cfg.endpoints);
    return json({ ok: true });
  }
  if (p === "/_api/hours") return json({ hours: await listHours(cfg.log_dir) });
  if (p === "/_api/logs") {
    const hour = url.searchParams.get("hour") || logHour();
    const from = url.searchParams.get("from");
    const to = url.searchParams.get("to");
    const endpoint = url.searchParams.get("endpoint") || "";
    const limit = Math.min(
      Number(url.searchParams.get("limit") ?? 100) || 100,
      500,
    );
    const offset = Math.max(
      Number(url.searchParams.get("offset") ?? 0) || 0,
      0,
    );
    let logs: LogMeta[] =
      from && to
        ? await readRange(cfg.log_dir, from, to)
        : await readLogs(cfg.log_dir, hour);
    if (endpoint) logs = logs.filter((l) => l.endpoint === endpoint);
    logs = logs.slice().reverse();
    const page = logs.slice(offset, offset + limit);
    return json({
      hour,
      offset,
      limit,
      total: logs.length,
      has_more: offset + page.length < logs.length,
      logs: page,
    });
  }
  const logOne = p.match(/^\/_api\/logs\/([^/]+)$/);
  if (logOne) {
    const hour = url.searchParams.get("hour") || logHour();
    const rec = await readFullLog(cfg.log_dir, hour, logOne[1]);
    if (!rec) return json({ error: "not found" }, 404);
    return json(rec);
  }
  return json({ error: "not found" }, 404);
}

async function proxy(req: Request, url: URL, cfg: Config): Promise<Response> {
  const parts = url.pathname.split("/").filter(Boolean);
  const name = parts[0];
  if (!name) return json({ error: "missing endpoint" }, 404);
  const ep = cfg.endpoints[name];
  if (!ep) return json({ error: `unknown endpoint: ${name}` }, 404);

  const restPath = "/" + parts.slice(1).join("/");
  const upstreamUrl = targetUrl(ep.base_url, restPath, url.search);

  const fwd = copyHeaders(req.headers, HOP);
  let reqBody = "";
  let reqBuf: Uint8Array | undefined;
  if (req.method !== "GET" && req.method !== "HEAD") {
    reqBuf = new Uint8Array(await req.arrayBuffer());
    reqBody = new TextDecoder().decode(reqBuf);
  }
  const reqMeta = parseRequestMeta(reqBody);
  const reqHeaders = redactHeaders(req.headers);

  const logAttempt = (
    ctx: { id: string; ts: string; started: number; attempt: number },
    status: number,
    resHeaders: Record<string, string>,
    resBody: string,
    error: string | null,
    stream: boolean,
  ) => {
    const meta = parseResponseMeta(resBody, stream);
    const rec: LogRecord = {
      id: ctx.id,
      ts: ctx.ts,
      endpoint: name,
      method: req.method,
      path: restPath + url.search,
      status,
      duration_ms: Date.now() - ctx.started,
      request_model: reqMeta.request_model,
      response_model: meta.response_model,
      prompt_tokens: meta.prompt_tokens,
      completion_tokens: meta.completion_tokens,
      total_tokens: meta.total_tokens,
      cached_tokens: meta.cached_tokens,
      stream,
      attempt: ctx.attempt,
      error: error ?? meta.error,
      request_headers: reqHeaders,
      request_body: reqBody,
      response_headers: resHeaders,
      response_body: resBody,
      ...sessionBits(reqBody, resBody, stream),
    };
    void appendLog(cfg.log_dir, rec);
  };

  const maxAttempts = ep.retry_count + 1;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    const ctx = {
      id: crypto.randomUUID(),
      ts: new Date().toISOString(),
      started: Date.now(),
      attempt,
    };
    let upstream: Response;
    try {
      upstream = await fetch(upstreamUrl, {
        method: req.method,
        headers: fwd,
        body: reqBuf,
        redirect: "manual",
      });
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e);
      logAttempt(ctx, 0, {}, "", msg, reqMeta.stream);
      if (attempt < maxAttempts) {
        await Bun.sleep(RETRY_INTERVAL_MS);
        continue;
      }
      return json({ error: "upstream fetch failed", detail: msg }, 502);
    }

    const outHeaders = copyHeaders(upstream.headers, RESP_SKIP);
    const resHeaders = redactHeaders(outHeaders);
    const stream =
      reqMeta.stream ||
      (upstream.headers.get("content-type") || "").includes(
        "text/event-stream",
      );

    if (upstream.status === 429 || upstream.status >= 500) {
      let buf = new Uint8Array();
      let err: string | null = null;
      try {
        if (upstream.body) buf = await readStream(upstream.body);
      } catch (e) {
        err = e instanceof Error ? e.message : String(e);
      }
      logAttempt(
        ctx,
        upstream.status,
        resHeaders,
        new TextDecoder().decode(buf),
        err,
        stream,
      );
      if (attempt < maxAttempts) {
        await Bun.sleep(RETRY_INTERVAL_MS);
        continue;
      }
      return new Response(buf, {
        status: upstream.status,
        headers: outHeaders,
      });
    }

    if (!upstream.body) {
      logAttempt(ctx, upstream.status, resHeaders, "", null, stream);
      return new Response(null, { status: upstream.status, headers: outHeaders });
    }

    const [toClient, toLog] = upstream.body.tee();
    void readStream(toLog)
      .then((buf) => {
        logAttempt(
          ctx,
          upstream.status,
          resHeaders,
          new TextDecoder().decode(buf),
          null,
          stream,
        );
      })
      .catch((e) => {
        logAttempt(
          ctx,
          upstream.status,
          resHeaders,
          "",
          e instanceof Error ? e.message : String(e),
          stream,
        );
      });

    return new Response(toClient, {
      status: upstream.status,
      headers: outHeaders,
    });
  }
  return json({ error: "upstream fetch failed" }, 502);
}

export async function start(override?: Partial<Config>) {
  const dataDir = join(process.cwd(), "data");
  const log_dir = override?.log_dir ?? join(dataDir, "logs");
  const endpointsFile =
    override?.endpointsFile ?? join(dataDir, "endpoints.json");
  const cfg: Config = {
    port: override?.port ?? 49342,
    log_dir,
    endpointsFile,
    endpoints: override?.endpoints ?? (await readEndpointsFile(endpointsFile)),
  };
  await mkdir(cfg.log_dir, { recursive: true });
  const htmlFile = Bun.file(join(import.meta.dir, "public", "index.html"));

  const server = Bun.serve({
    port: cfg.port,
    idleTimeout: 0,
    async fetch(req) {
      const url = new URL(req.url);
      if (url.pathname === "/" || url.pathname === "/index.html") {
        return new Response(htmlFile, {
          headers: {
            "content-type": "text/html; charset=utf-8",
            "cache-control": "no-store",
          },
        });
      }
      if (url.pathname === "/favicon.ico")
        return new Response(null, { status: 204 });
      if (url.pathname.startsWith("/_api/")) return handleApi(req, url, cfg);
      return proxy(req, url, cfg);
    },
  });

  console.log(`dashboard http://localhost:${server.port}`);
  return server;
}

if (import.meta.main) {
  start();
}
