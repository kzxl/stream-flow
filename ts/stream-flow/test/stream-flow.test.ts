import { describe, it } from "node:test";
import assert from "node:assert/strict";
import { SseLineParser, StreamCoalescer, StreamFlowClient } from "../src/index.ts";
import type { SseEvent, StreamClientState, StreamEnvelope, TopicSubscribeResult } from "../src/index.ts";

const collect = () => {
  const events: SseEvent[] = [], comments: string[] = [];
  const p = new SseLineParser(e => events.push(e), c => comments.push(c));
  return { p, events, comments };
};

describe("SseLineParser", () => {
  it("reassembles events split at arbitrary chunk boundaries", () => {
    const { p, events } = collect();
    const text = "event: upsert\nid: e1:1\ndata: {\"a\":1}\n\n";
    for (const ch of text) p.push(ch);
    assert.deepEqual(events, [{ event: "upsert", data: "{\"a\":1}", id: "e1:1" }]);
  });

  it("handles \\r\\n, lone \\r and a \\r\\n split across chunks", () => {
    const { p, events } = collect();
    p.push("data: a\r\n\r\ndata: b\r\rdata: c\r");
    p.push("\n\r");
    p.push("\n");
    assert.deepEqual(events.map(e => e.data), ["a", "b", "c"]);
  });

  it("joins multi-line data and strips only one leading space", () => {
    const { p, events } = collect();
    p.push("data:line1\ndata:  line2\ndata\n\n");
    assert.equal(events[0]!.data, "line1\n line2\n");
    assert.equal(events[0]!.event, "message");
  });

  it("reports comments (heartbeat) without dispatching events", () => {
    const { p, events, comments } = collect();
    p.push(":ping\n\n: keep\n\n");
    assert.deepEqual(comments, ["ping", "keep"]);
    assert.equal(events.length, 0);
  });

  it("persists id across events and ignores ids containing NUL", () => {
    const { p, events } = collect();
    p.push("id: e1:7\ndata: x\n\ndata: y\n\nid: bad\0id\ndata: z\n\n");
    assert.deepEqual(events.map(e => e.id), ["e1:7", "e1:7", "e1:7"]);
    assert.equal(p.lastEventId, "e1:7");
  });
});

const env = (o: Partial<StreamEnvelope> & Pick<StreamEnvelope, "op">): StreamEnvelope => ({ topic: "t", epoch: "e", seq: 1, ...o });

describe("StreamCoalescer", () => {
  const make = (extra = {}) => {
    let t = 1000;
    const c = new StreamCoalescer({ autoStart: false, now: () => t, ...extra });
    return { c, tick: (ms: number) => (t += ms) };
  };

  it("compacts a burst per key, merging patches and keeping arrival order", () => {
    const { c } = make();
    c.enqueue(env({ op: "upsert", key: "1", ver: 1, payload: { a: 1, b: 1 } }));
    c.enqueue(env({ op: "upsert", key: "2", ver: 1, payload: { a: 2 } }));
    c.enqueue(env({ op: "patch", key: "1", ver: 2, payload: { b: 9 } }));
    c.enqueue(env({ op: "patch", key: "1", ver: 3, payload: { c: 3 } }));
    const b = c.flushNow()!;
    assert.deepEqual(b.envelopes.map(e => [e.key, e.op, e.ver, e.payload]), [
      ["2", "upsert", 1, { a: 2 }],
      ["1", "upsert", 3, { a: 1, b: 9, c: 3 }],
    ]);
    assert.equal(c.metrics.receivedCount, 4);
    assert.equal(c.metrics.coalescedCount, 2);
    assert.equal(c.metrics.flushedBatchCount, 1);
    assert.equal(c.flushNow(), null);
  });

  it("drops stale versions", () => {
    const { c } = make();
    c.enqueue(env({ op: "upsert", key: "1", ver: 5 }));
    c.flushNow();
    c.enqueue(env({ op: "upsert", key: "1", ver: 5 }));
    c.enqueue(env({ op: "patch", key: "1", ver: 3 }));
    assert.equal(c.metrics.staleDroppedCount, 2);
    assert.equal(c.flushNow(), null);
  });

  it("blocks resurrection within tombstone TTL and allows it after expiry", () => {
    const { c, tick } = make({ tombstoneTtlMs: 1000 });
    c.enqueue(env({ op: "delete", key: "1", ver: 5 }));
    c.enqueue(env({ op: "upsert", key: "1", ver: 4 }));
    c.enqueue(env({ op: "upsert", key: "1" }));
    assert.equal(c.metrics.staleDroppedCount, 2);
    assert.deepEqual(c.flushNow()!.envelopes.map(e => e.op), ["delete"]);
    tick(999);
    c.enqueue(env({ op: "patch", key: "1" }));
    assert.equal(c.metrics.staleDroppedCount, 3);
    tick(1);
    c.enqueue(env({ op: "upsert", key: "1", ver: 4 }));
    assert.deepEqual(c.flushNow()!.envelopes.map(e => [e.op, e.ver]), [["upsert", 4]]);
  });

  it("allows a newer version to re-create a deleted key", () => {
    const { c } = make();
    c.enqueue(env({ op: "delete", key: "1", ver: 5 }));
    c.enqueue(env({ op: "upsert", key: "1", ver: 6 }));
    assert.deepEqual(c.flushNow()!.envelopes.map(e => e.op), ["upsert"]);
  });

  it("bounds the version table with LRU eviction (maxTrackedKeys)", () => {
    const { c } = make({ maxTrackedKeys: 2 });
    c.enqueue(env({ op: "upsert", key: "a", ver: 5 }));
    c.enqueue(env({ op: "upsert", key: "b", ver: 5 }));
    c.enqueue(env({ op: "upsert", key: "a", ver: 6 })); // refreshes "a" -> "b" is now the oldest
    c.enqueue(env({ op: "upsert", key: "c", ver: 5 })); // evicts "b"
    c.flushNow();
    c.enqueue(env({ op: "upsert", key: "a", ver: 6 })); // still tracked -> stale
    c.enqueue(env({ op: "upsert", key: "c", ver: 5 })); // still tracked -> stale
    assert.equal(c.metrics.staleDroppedCount, 2);
    c.enqueue(env({ op: "upsert", key: "b", ver: 1 })); // evicted -> accepted
    assert.deepEqual(c.flushNow()!.envelopes.map(e => [e.key, e.ver]), [["b", 1]]);
    assert.equal(c.metrics.staleDroppedCount, 2);
  });

  it("keeps the version guard after a re-create once the old tombstone would have expired", () => {
    const { c, tick } = make({ tombstoneTtlMs: 1000 });
    c.enqueue(env({ op: "delete", key: "1", ver: 5 }));
    c.enqueue(env({ op: "upsert", key: "1", ver: 7 }));
    c.flushNow();
    tick(2000);
    c.enqueue(env({ op: "upsert", key: "1", ver: 6 }));
    assert.equal(c.metrics.staleDroppedCount, 1);
    assert.equal(c.flushNow(), null);
  });

  it("suppresses self echoes until the TTL expires", () => {
    const { c, tick } = make({ echoSuppressionTtlMs: 500 });
    c.recordLocalMutation("me-1");
    c.enqueue(env({ op: "upsert", key: "1", ver: 1, origin: "me-1" }));
    c.enqueue(env({ op: "upsert", key: "2", ver: 1, origin: "other" }));
    assert.equal(c.metrics.echoSuppressedCount, 1);
    assert.deepEqual(c.flushNow()!.envelopes.map(e => e.key), ["2"]);
    tick(500);
    c.enqueue(env({ op: "upsert", key: "3", ver: 1, origin: "me-1" }));
    assert.deepEqual(c.flushNow()!.envelopes.map(e => e.key), ["3"]);

    const off = make({ suppressSelfEcho: false }).c;
    off.recordLocalMutation("me");
    off.enqueue(env({ op: "signal", origin: "me" }));
    assert.deepEqual(off.flushNow()!.signals, ["t"]);
  });

  it("dedupes signals per topic and lets resync supersede pending keyed items", () => {
    const { c } = make();
    c.enqueue(env({ op: "signal", topic: "a" }));
    c.enqueue(env({ op: "signal", topic: "a" }));
    c.enqueue(env({ op: "upsert", topic: "b", key: "1" }));
    c.enqueue(env({ op: "upsert", topic: "c", key: "1" }));
    c.enqueue(env({ op: "resync", topic: "b" }));
    c.enqueue(env({ op: "heartbeat" }));
    const b = c.flushNow()!;
    assert.deepEqual(b.signals, ["a"]);
    assert.deepEqual(b.resync, ["b"]);
    assert.deepEqual(b.envelopes.map(e => e.topic), ["c"]);
  });

  it("treats ver=0 as unversioned and accepts repeated updates", () => {
    const c = new StreamCoalescer({ autoStart: false });
    c.enqueue(env({ seq: 1, op: "upsert", key: "k", ver: 0, payload: { v: 1 } }));
    c.enqueue(env({ seq: 2, op: "upsert", key: "k", ver: 0, payload: { v: 2 } }));
    const b = c.flushNow()!;
    assert.equal(c.metrics.staleDroppedCount, 0);
    assert.equal(b.envelopes.length, 1);
    assert.deepEqual(b.envelopes[0]!.payload, { v: 2 });
  });

  it("auto-flushes on the interval and stops after dispose", async () => {
    const batches: unknown[] = [];
    const c = new StreamCoalescer({ flushIntervalMs: 5, onFlush: b => batches.push(b) });
    c.enqueue(env({ op: "signal" }));
    await waitFor(() => batches.length === 1);
    c.dispose();
  });
});

async function waitFor(pred: () => boolean, ms = 2000): Promise<void> {
  const end = Date.now() + ms;
  while (!pred()) {
    if (Date.now() > end) throw new Error("waitFor timeout");
    await new Promise(r => setTimeout(r, 2));
  }
}

class MockServer {
  calls: { url: string; init: RequestInit | undefined }[] = [];
  streams: { url: string; signal: AbortSignal | undefined; ctrl: ReadableStreamDefaultController<Uint8Array> }[] = [];
  subs: TopicSubscribeResult[] = [];
  #enc = new TextEncoder();

  fetch = (async (input: string | URL | Request, init?: RequestInit) => {
    const url = String(input);
    this.calls.push({ url, init });
    if (url.endsWith("/ticket")) return Response.json({ ticket: "tk" + this.calls.length });
    if (url.endsWith("/subs")) return Response.json(this.subs);
    let ctrl!: ReadableStreamDefaultController<Uint8Array>;
    const body = new ReadableStream<Uint8Array>({ start: c => void (ctrl = c) });
    this.streams.push({ url, signal: init?.signal ?? undefined, ctrl });
    return new Response(body, { headers: { "content-type": "text/event-stream" } });
  }) as typeof fetch;

  send(text: string, i = this.streams.length - 1): void {
    this.streams[i]!.ctrl.enqueue(this.#enc.encode(text));
  }

  event(name: string, data: unknown, i?: number): void {
    this.send(`event: ${name}\ndata: ${JSON.stringify(data)}\n\n`, i);
  }
}

const hello = (seq = 5, hb = 1000) => ({
  connId: "c1",
  heartbeatMs: hb,
  topics: [{ topic: "orders", epoch: "e1", seq, allowed: true }],
});

describe("StreamFlowClient", () => {
  it("exchanges a ticket, handshakes, subscribes dynamically and delivers live events", async () => {
    const s = new MockServer(), got: StreamEnvelope[] = [], states: StreamClientState[] = [];
    const c = new StreamFlowClient({
      baseUrl: "http://api/", ticket: true, topics: ["orders"], fetch: s.fetch,
      headers: async () => ({ authorization: "Bearer x" }),
      onEnvelope: e => got.push(e), onStateChanged: st => states.push(st),
    });
    const ready = c.connect();
    await waitFor(() => s.streams.length === 1);
    assert.equal(s.calls[0]!.url, "http://api/rt/ticket");
    assert.equal((s.calls[0]!.init!.headers as Record<string, string>).authorization, "Bearer x");
    const u = new URL(s.streams[0]!.url);
    assert.equal(u.pathname, "/rt/stream");
    assert.equal(u.searchParams.get("ticket"), "tk1");
    assert.equal(u.searchParams.get("topics"), "orders");

    s.event("connected", hello());
    const h = await ready;
    assert.equal(h.connId, "c1");
    assert.equal(c.state, "open");
    assert.deepEqual(c.getCursor("orders"), { epoch: "e1", seq: 5 });

    s.subs = [{ topic: "lots", epoch: "e2", seq: 9, allowed: true }];
    const res = await c.subscribe(["lots"]);
    assert.deepEqual(res, s.subs);
    const sub = s.calls.at(-1)!;
    assert.equal(sub.url, "http://api/rt/sessions/c1/subs");
    assert.deepEqual(JSON.parse(sub.init!.body as string), { add: [{ topic: "lots" }] });
    assert.deepEqual(c.getCursor("lots"), { epoch: "e2", seq: 9 });

    s.send(`event: upsert\nid: e1:6\ndata: ${JSON.stringify({ topic: "orders", epoch: "e1", seq: 6, op: "upsert", key: "42", ver: 2, payload: { qty: 3 } })}\n\n`);
    await waitFor(() => got.length === 1);
    assert.equal(got[0]!.key, "42");
    assert.deepEqual(got[0]!.payload, { qty: 3 });
    assert.deepEqual(c.getCursor("orders"), { epoch: "e1", seq: 6 });

    await c.unsubscribe(["lots"]);
    assert.deepEqual(JSON.parse(s.calls.at(-1)!.init!.body as string), { remove: ["lots"] });
    assert.equal(c.getCursor("lots"), undefined);

    c.close();
    assert.deepEqual(states, ["connecting", "open", "closed"]);
  });

  it("raises resync for denied-gap subscriptions and resync envelopes", async () => {
    const s = new MockServer(), resync: string[] = [];
    const c = new StreamFlowClient({ baseUrl: "http://api", fetch: s.fetch, onResyncRequired: t => resync.push(t) });
    const ready = c.connect();
    await waitFor(() => s.streams.length === 1);
    s.event("connected", { connId: "c9" });
    await ready;
    s.subs = [
      { topic: "a", epoch: "e5", seq: 100, allowed: true, resyncRequired: true },
      { topic: "b", epoch: "", seq: 0, allowed: false, denyReason: "forbidden" },
    ];
    await c.subscribe(["a", "b"]);
    assert.deepEqual(c.getCursor("a"), { epoch: "e5", seq: 100 });
    assert.equal(c.getCursor("b"), undefined);
    s.event("resync", { topic: "x", epoch: "e1", seq: 3 });
    await waitFor(() => resync.length === 2);
    assert.deepEqual(resync, ["a", "x"]);
    c.close();
  });

  it("reconnects with backoff and resumes from tracked cursors", async () => {
    const s = new MockServer(), states: StreamClientState[] = [];
    const c = new StreamFlowClient({
      baseUrl: "http://api", topics: ["orders", "lots"], fetch: s.fetch,
      backoffBaseMs: 1, random: () => 0, onStateChanged: st => states.push(st),
    });
    const ready = c.connect();
    await waitFor(() => s.streams.length === 1);
    s.event("connected", hello());
    await ready;
    s.event("patch", { topic: "orders", epoch: "e1", seq: 7, op: "patch", key: "1" });
    await waitFor(() => c.getCursor("orders")?.seq === 7);
    s.streams[0]!.ctrl.close();
    await waitFor(() => s.streams.length === 2);
    const u = new URL(s.streams[1]!.url);
    assert.equal(u.searchParams.get("topics"), "orders,lots");
    assert.equal(u.searchParams.get("cursors"), "orders|e1|7");
    assert.ok(states.includes("reconnecting"));
    s.event("connected", hello(7));
    await waitFor(() => c.state === "open");
    assert.deepEqual(c.getCursor("orders"), { epoch: "e1", seq: 7 });
    c.close();
  });

  it("keeps the stream alive on :ping and aborts a silent socket via the watchdog", async () => {
    const s = new MockServer(), errors: unknown[] = [];
    const c = new StreamFlowClient({
      baseUrl: "http://api", fetch: s.fetch, heartbeatMs: 40, backoffBaseMs: 1, random: () => 0,
      onError: e => errors.push(e),
    });
    const ready = c.connect();
    await waitFor(() => s.streams.length === 1);
    s.event("connected", hello(5, 40));
    await ready;
    for (let i = 0; i < 6; i++) {
      await new Promise(r => setTimeout(r, 15));
      s.send(":ping\n\n", 0);
    }
    assert.equal(errors.length, 0);
    assert.equal(s.streams.length, 1);
    await waitFor(() => s.streams.length === 2);
    assert.equal(s.streams[0]!.signal!.aborted, true);
    assert.match(String((errors[0] as Error).message), /heartbeat timeout/);
    c.close();
    assert.equal(s.streams[1]!.signal!.aborted, true);
  });
});
