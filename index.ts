import {
  appendFile,
  mkdir,
  readdir,
  readFile,
  stat,
  writeFile,
} from "node:fs/promises";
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

export type Endpoint = { base_url: string };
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
  stream: boolean;
  error: string | null;
  request_headers: Record<string, string>;
  request_body: string;
  response_headers: Record<string, string>;
  response_body: string;
};

type UsageBits = {
  response_model: string | null;
  prompt_tokens: number | null;
  completion_tokens: number | null;
  total_tokens: number | null;
  error: string | null;
};

function num(v: unknown): number | null {
  if (typeof v === "number" && Number.isFinite(v)) return v;
  if (typeof v === "string" && v.trim() !== "" && Number.isFinite(Number(v))) {
    return Number(v);
  }
  return null;
}

function usageFrom(
  u: unknown,
): Pick<UsageBits, "prompt_tokens" | "completion_tokens" | "total_tokens"> {
  if (!u || typeof u !== "object") {
    return { prompt_tokens: null, completion_tokens: null, total_tokens: null };
  }
  const o = u as Record<string, unknown>;
  const prompt_tokens = num(o.prompt_tokens) ?? num(o.input_tokens);
  const completion_tokens = num(o.completion_tokens) ?? num(o.output_tokens);
  const total_tokens =
    num(o.total_tokens) ??
    (prompt_tokens != null && completion_tokens != null
      ? prompt_tokens + completion_tokens
      : null);
  return { prompt_tokens, completion_tokens, total_tokens };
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
  const path =
    restPath === "/"
      ? ""
      : restPath.startsWith("/")
        ? restPath
        : `/${restPath}`;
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

export function parseEndpointInput(
  name: unknown,
  base_url: unknown,
): { name: string; base_url: string } {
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
  return { name: n, base_url: u };
}

async function readEndpointsFile(
  path: string,
): Promise<Record<string, Endpoint>> {
  try {
    const raw = JSON.parse(await readFile(path, "utf8"));
    if (!raw || typeof raw !== "object" || Array.isArray(raw)) return {};
    return raw as Record<string, Endpoint>;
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
      })),
    });
  }
  if (p === "/_api/endpoints" && req.method === "POST") {
    let body: { name?: unknown; base_url?: unknown };
    try {
      body = await req.json();
    } catch {
      return json({ error: "invalid json" }, 400);
    }
    try {
      const { name, base_url } = parseEndpointInput(body.name, body.base_url);
      cfg.endpoints[name] = { base_url };
      await writeEndpointsFile(cfg.endpointsFile, cfg.endpoints);
      return json({ ok: true, name, base_url });
    } catch (e) {
      return json({ error: e instanceof Error ? e.message : String(e) }, 400);
    }
  }
  const del = p.match(/^\/_api\/endpoints\/([^/]+)$/);
  if (del && req.method === "DELETE") {
    const name = decodeURIComponent(del[1]);
    delete cfg.endpoints[name];
    await writeEndpointsFile(cfg.endpointsFile, cfg.endpoints);
    return json({ ok: true });
  }
  if (p === "/_api/hours") return json({ hours: await listHours(cfg.log_dir) });
  if (p === "/_api/logs") {
    const hour = url.searchParams.get("hour") || logHour();
    const endpoint = url.searchParams.get("endpoint") || "";
    const limit = Math.min(
      Number(url.searchParams.get("limit") ?? 100) || 100,
      500,
    );
    const offset = Math.max(
      Number(url.searchParams.get("offset") ?? 0) || 0,
      0,
    );
    let logs = await readLogs(cfg.log_dir, hour);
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
  const one = p.match(/^\/_api\/logs\/([^/]+)$/);
  if (one) {
    const hour = url.searchParams.get("hour") || logHour();
    const rec = await readFullLog(cfg.log_dir, hour, one[1]);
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
  const started = Date.now();
  const id = crypto.randomUUID();
  const ts = new Date().toISOString();

  const fwd = copyHeaders(req.headers, HOP);
  let reqBody = "";
  let reqBuf: Uint8Array | undefined;
  if (req.method !== "GET" && req.method !== "HEAD") {
    reqBuf = new Uint8Array(await req.arrayBuffer());
    reqBody = new TextDecoder().decode(reqBuf);
  }
  const reqMeta = parseRequestMeta(reqBody);
  const reqHeaders = redactHeaders(req.headers);

  const finish = (
    status: number,
    resHeaders: Record<string, string>,
    resBody: string,
    error: string | null,
    stream: boolean,
  ) => {
    const meta = parseResponseMeta(resBody, stream);
    const rec: LogRecord = {
      id,
      ts,
      endpoint: name,
      method: req.method,
      path: restPath + url.search,
      status,
      duration_ms: Date.now() - started,
      request_model: reqMeta.request_model,
      response_model: meta.response_model,
      prompt_tokens: meta.prompt_tokens,
      completion_tokens: meta.completion_tokens,
      total_tokens: meta.total_tokens,
      stream,
      error: error ?? meta.error,
      request_headers: reqHeaders,
      request_body: reqBody,
      response_headers: resHeaders,
      response_body: resBody,
    };
    void appendLog(cfg.log_dir, rec);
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
    finish(0, {}, "", msg, reqMeta.stream);
    return json({ error: "upstream fetch failed", detail: msg }, 502);
  }

  const outHeaders = copyHeaders(upstream.headers, RESP_SKIP);
  const resHeaders = redactHeaders(outHeaders);
  const stream =
    reqMeta.stream ||
    (upstream.headers.get("content-type") || "").includes("text/event-stream");

  if (!upstream.body) {
    finish(upstream.status, resHeaders, "", null, stream);
    return new Response(null, { status: upstream.status, headers: outHeaders });
  }

  const [toClient, toLog] = upstream.body.tee();
  void readStream(toLog)
    .then((buf) => {
      finish(
        upstream.status,
        resHeaders,
        new TextDecoder().decode(buf),
        null,
        stream,
      );
    })
    .catch((e) => {
      finish(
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
