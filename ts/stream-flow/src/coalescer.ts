import type { CoalescedBatch, CoalescerOptions, StreamEnvelope } from "./types.ts";

const obj = (v: unknown): v is Record<string, unknown> => !!v && typeof v === "object" && !Array.isArray(v);

/**
 * Buffers envelopes and flushes compacted batches: last-writer-wins per `topic+key`, monotonic `ver`
 * guard, delete tombstones (resurrection guard within TTL) and suppression of self-originated echoes.
 */
export class StreamCoalescer {
  readonly metrics = { receivedCount: 0, coalescedCount: 0, staleDroppedCount: 0, echoSuppressedCount: 0, flushedBatchCount: 0 };
  #o: CoalescerOptions;
  #now: () => number;
  #pending = new Map<string, StreamEnvelope>();
  #signals = new Set<string>();
  #resync = new Set<string>();
  #vers = new Map<string, number>();
  #tombs = new Map<string, number>();
  #echo = new Map<string, number>();
  #timer: ReturnType<typeof setInterval> | undefined;

  constructor(o: CoalescerOptions = {}) {
    this.#o = o;
    this.#now = o.now ?? Date.now;
    if (o.autoStart !== false) this.#timer = setInterval(() => this.flushNow(), o.flushIntervalMs ?? 100);
  }

  /** Remember a mutation this client issued so its server echo (matching `origin`) is dropped. */
  recordLocalMutation(originId: string): void {
    this.#echo.set(originId, this.#now() + (this.#o.echoSuppressionTtlMs ?? 60000));
  }

  enqueue(e: StreamEnvelope): void {
    const m = this.metrics, now = this.#now(), op = e.op;
    m.receivedCount++;
    if (op === "heartbeat") return;
    if (this.#o.suppressSelfEcho !== false && e.origin && (this.#echo.get(e.origin) ?? 0) > now) {
      m.echoSuppressedCount++;
      return;
    }
    if (op === "resync" || op === "signal") {
      const set = op === "resync" ? this.#resync : this.#signals;
      if (set.has(e.topic)) m.coalescedCount++;
      set.add(e.topic);
      if (op === "resync") for (const [k, p] of this.#pending) if (p.topic === e.topic) this.#pending.delete(k);
      return;
    }
    const id = e.topic + "\0" + (e.key ?? e.epoch + ":" + e.seq), v = e.ver;
    const tomb = this.#tombs.get(id);
    if (tomb !== undefined && tomb <= now) this.#purge(id);
    const vs = this.#vers, last = vs.get(id), hasV = v != null && v > 0;
    if ((hasV && last != null && v <= last) || (!hasV && op !== "delete" && tomb !== undefined && tomb > now)) {
      m.staleDroppedCount++;
      return;
    }
    // O(1) LRU via Map insertion order: re-insert as newest, evict the oldest beyond maxTrackedKeys.
    if (hasV && (vs.delete(id), vs.set(id, v).size > (this.#o.maxTrackedKeys ?? 5e4))) vs.delete(vs.keys().next().value!);
    // A re-create past a live tombstone drops it so its expiry cannot purge the newer version.
    if (op === "delete") this.#tombs.set(id, now + (this.#o.tombstoneTtlMs ?? 45000));
    else this.#tombs.delete(id);
    const prev = this.#pending.get(id);
    let next = e;
    if (prev) {
      m.coalescedCount++;
      this.#pending.delete(id);
      if (op === "patch" && prev.op !== "delete" && obj(prev.payload) && obj(e.payload)) next = { ...e, op: prev.op, payload: { ...prev.payload, ...e.payload } };
    }
    this.#pending.set(id, next);
  }

  flushNow(): CoalescedBatch | null {
    const now = this.#now();
    for (const [k, t] of this.#tombs) if (t <= now) this.#purge(k);
    for (const [k, t] of this.#echo) if (t <= now) this.#echo.delete(k);
    if (!this.#pending.size && !this.#signals.size && !this.#resync.size) return null;
    const b: CoalescedBatch = { envelopes: [...this.#pending.values()], signals: [...this.#signals], resync: [...this.#resync] };
    this.#pending.clear();
    this.#signals.clear();
    this.#resync.clear();
    this.metrics.flushedBatchCount++;
    this.#o.onFlush?.(b);
    return b;
  }

  dispose(): void {
    clearInterval(this.#timer);
    this.#pending.clear();
    this.#signals.clear();
    this.#resync.clear();
  }

  #purge(id: string): void {
    this.#tombs.delete(id);
    this.#vers.delete(id);
  }
}
