import { SseLineParser } from "./sse-parser.ts";
import type {
  ConnectedHandshake, StreamClientOptions, StreamClientState, StreamCursor, StreamEnvelope, TopicSubscribeItem, TopicSubscribeResult,
} from "./types.ts";

const EVENTS = ["connected", "signal", "upsert", "patch", "delete", "resync", "heartbeat"];

/**
 * StreamFlow SSE client: optional ticket exchange, streaming `fetch` (or `EventSource`) transport,
 * heartbeat watchdog, exponential backoff with jitter, and per-topic cursor resume.
 */
export class StreamFlowClient {
  state: StreamClientState = "idle";
  connId: string | undefined;
  #o: StreamClientOptions;
  #f: typeof fetch | undefined;
  #topics: Set<string>;
  #cursors = new Map<string, StreamCursor>();
  #hb: number;
  #attempt = 0;
  #closed = true;
  #kill: (() => void) | undefined;
  #dogT: ReturnType<typeof setTimeout> | undefined;
  #wake: (() => void) | undefined;
  #ready: ((h: ConnectedHandshake) => void) | undefined;

  constructor(o: StreamClientOptions) {
    this.#o = o;
    this.#f = o.fetch ?? (globalThis.fetch && globalThis.fetch.bind(globalThis));
    this.#topics = new Set(o.topics);
    this.#hb = o.heartbeatMs ?? 15000;
  }

  getCursor(topic: string): StreamCursor | undefined {
    return this.#cursors.get(topic);
  }

  /** Starts the connection loop; resolves on the first `connected` handshake. */
  connect(): Promise<ConnectedHandshake> {
    const p = new Promise<ConnectedHandshake>(r => (this.#ready = r));
    if (this.#closed) {
      this.#closed = false;
      void this.#run();
    }
    return p;
  }

  close(): void {
    this.#closed = true;
    this.connId = undefined;
    this.#kill?.();
    this.#wake?.();
    this.#set("closed");
  }

  async subscribe(items: (string | TopicSubscribeItem)[]): Promise<TopicSubscribeResult[]> {
    const add = items.map(i => {
      const it = typeof i === "string" ? { topic: i } : i, c = this.#cursors.get(it.topic);
      this.#topics.add(it.topic);
      return c && it.sinceEpoch == null ? { ...it, sinceEpoch: c.epoch, sinceSeq: c.seq } : it;
    });
    if (!this.connId) return [];
    const res: TopicSubscribeResult[] = (await this.#subs({ add })) ?? [];
    res.forEach(r => this.#apply(r));
    return res;
  }

  async unsubscribe(topics: string[]): Promise<void> {
    for (const t of topics) this.#topics.delete(t), this.#cursors.delete(t);
    if (this.connId) await this.#subs({ remove: topics });
  }

  #subs(body: unknown) {
    return this.#post(`/sessions/${encodeURIComponent(this.connId!)}/subs`, body);
  }

  async #post(path: string, body?: unknown) {
    const r = await this.#f!(this.#url(path), {
      method: "POST",
      headers: { ...(await this.#headers()), "content-type": "application/json" },
      body: JSON.stringify(body ?? {}),
    });
    if (!r.ok) throw new Error(`StreamFlow ${path}: HTTP ${r.status}`);
    const t = await r.text();
    return t ? JSON.parse(t) : undefined;
  }

  #url(path: string): string {
    return this.#o.baseUrl.replace(/\/$/, "") + (this.#o.prefix ?? "/rt") + path;
  }

  async #headers(): Promise<Record<string, string>> {
    const h = this.#o.headers;
    return (typeof h === "function" ? await h() : h) ?? {};
  }

  #set(s: StreamClientState): void {
    if (s !== this.state) this.#o.onStateChanged?.((this.state = s));
  }

  async #run(): Promise<void> {
    while (!this.#closed) {
      this.#set(this.#attempt ? "reconnecting" : "connecting");
      try {
        await this.#open();
      } catch (e) {
        if (!this.#closed && (e as Error)?.name !== "AbortError") this.#o.onError?.(e);
      }
      clearTimeout(this.#dogT);
      this.#kill = undefined;
      this.connId = undefined;
      if (this.#closed) break;
      this.#set("reconnecting");
      const o = this.#o, d = Math.min(o.backoffMaxMs ?? 30000, (o.backoffBaseMs ?? 500) * 2 ** this.#attempt++);
      await new Promise<void>(r => {
        const t = setTimeout(r, d / 2 + (o.random ?? Math.random)() * d / 2);
        this.#wake = () => (clearTimeout(t), r());
      });
    }
  }

  async #open(): Promise<void> {
    const o = this.#o, q = new URLSearchParams(), t = [...this.#topics];
    if (t.length) {
      q.set("topics", t.join(","));
      const cs = t.flatMap(x => { const c = this.#cursors.get(x); return c ? [`${x}|${c.epoch}|${c.seq}`] : []; });
      if (cs.length) q.set("cursors", cs.join(","));
    }
    if (o.ticket) q.set("ticket", (await this.#post("/ticket")).ticket);
    if (this.#closed) return;
    const url = this.#url("/stream?" + q), ES = o.EventSource ?? globalThis.EventSource;
    if ((o.transport ?? (this.#f ? "fetch" : "eventsource")) === "eventsource") {
      return new Promise(res => {
        const es = new ES(url);
        this.#kill = () => (es.close(), res());
        es.onerror = this.#kill;
        for (const n of EVENTS) es.addEventListener(n, e => (this.#dog(), this.#ev(n, (e as MessageEvent).data)));
        this.#dog();
      });
    }
    const ac = new AbortController(), p = new SseLineParser(e => this.#ev(e.event, e.data));
    let rd: ReadableStreamDefaultReader<string> | undefined;
    this.#kill = () => (ac.abort(), rd?.cancel().catch(() => {}));
    this.#dog();
    const r = await this.#f!(url, { headers: { ...(await this.#headers()), accept: "text/event-stream" }, signal: ac.signal });
    if (!r.ok || !r.body) throw new Error(`StreamFlow stream: HTTP ${r.status}`);
    rd = r.body.pipeThrough(new TextDecoderStream()).getReader();
    for (;;) {
      const { done, value } = await rd.read();
      if (done || ac.signal.aborted) return;
      this.#dog();
      p.push(value);
    }
  }

  /** Heartbeat watchdog: any traffic re-arms it; silence for 2.5x heartbeat aborts the socket. */
  #dog(): void {
    clearTimeout(this.#dogT);
    this.#dogT = setTimeout(() => {
      this.#o.onError?.(new Error("StreamFlow heartbeat timeout"));
      this.#kill?.();
    }, this.#hb * 2.5);
  }

  #ev(name: string, data: string): void {
    try {
      const o = this.#o, j = JSON.parse(data);
      if (name === "connected") {
        const h = j as ConnectedHandshake;
        this.connId = h.connId;
        if (h.heartbeatMs) this.#hb = h.heartbeatMs;
        this.#attempt = 0;
        h.topics?.forEach(r => this.#apply(r));
        this.#dog();
        this.#set("open");
        o.onConnected?.(h);
        this.#ready?.(h);
        this.#ready = undefined;
        return;
      }
      const e = j as StreamEnvelope;
      e.op ??= name as StreamEnvelope["op"];
      if (e.op === "heartbeat") return;
      if (e.topic && e.epoch) this.#cursors.set(e.topic, { epoch: e.epoch, seq: e.seq });
      if (e.op === "resync") o.onResyncRequired?.(e.topic);
      o.onEnvelope?.(e);
    } catch (e) {
      this.#o.onError?.(e);
    }
  }

  #apply(r: TopicSubscribeResult): void {
    if (!r.allowed) return void this.#topics.delete(r.topic);
    if (r.resyncRequired || !this.#cursors.has(r.topic)) this.#cursors.set(r.topic, { epoch: r.epoch, seq: r.seq });
    if (r.resyncRequired) this.#o.onResyncRequired?.(r.topic);
  }
}
