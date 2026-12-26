/** Wire operation codes (mirrors StreamFlow.Abstractions.StreamOp, lower-case SSE event names). */
export type StreamOp = "signal" | "upsert" | "patch" | "delete" | "resync" | "heartbeat";

/** `epoch:seq` position of an event within a topic. */
export interface StreamCursor {
  epoch: string;
  seq: number;
}

/** JSON payload of a change-feed SSE frame. */
export interface StreamEnvelope<T = unknown> extends StreamCursor {
  topic: string;
  op: StreamOp;
  key?: string | null;
  ver?: number;
  origin?: string | null;
  ts?: string;
  payload?: T;
}

export interface TopicSubscribeItem {
  topic: string;
  sinceEpoch?: string;
  sinceSeq?: number;
}

export interface TopicSubscribeResult extends StreamCursor {
  topic: string;
  allowed: boolean;
  denyReason?: string | null;
  replayed?: boolean;
  resyncRequired?: boolean;
}

/** Payload of the initial `connected` SSE event. */
export interface ConnectedHandshake {
  connId: string;
  heartbeatMs?: number;
  topics?: TopicSubscribeResult[];
}

/** Compacted output of one coalescer flush. */
export interface CoalescedBatch {
  /** Keyed upsert/patch/delete envelopes, last-writer-wins per `topic+key`, in arrival order. */
  envelopes: StreamEnvelope[];
  /** Topics that received at least one `signal` since the previous flush. */
  signals: string[];
  /** Topics that must reload their snapshot. */
  resync: string[];
}

export type StreamClientState = "idle" | "connecting" | "open" | "reconnecting" | "closed";

export type HeaderSource = Record<string, string> | (() => Record<string, string> | Promise<Record<string, string>>);

export interface StreamClientOptions {
  baseUrl: string;
  /** Route prefix, default `/rt`. */
  prefix?: string;
  topics?: string[];
  headers?: HeaderSource;
  /** Exchange headers for a single-use `?ticket=` before opening the stream. */
  ticket?: boolean;
  /** Default `fetch` when available, otherwise `eventsource`. */
  transport?: "fetch" | "eventsource";
  fetch?: typeof fetch;
  EventSource?: typeof EventSource;
  /** Expected server heartbeat interval; watchdog fires after 2.5x. Default 15000. */
  heartbeatMs?: number;
  backoffBaseMs?: number;
  backoffMaxMs?: number;
  random?: () => number;
  onEnvelope?: (envelope: StreamEnvelope) => void;
  onResyncRequired?: (topic: string) => void;
  onStateChanged?: (state: StreamClientState) => void;
  onError?: (error: unknown) => void;
  onConnected?: (handshake: ConnectedHandshake) => void;
}

export interface CoalescerOptions {
  flushIntervalMs?: number;
  tombstoneTtlMs?: number;
  echoSuppressionTtlMs?: number;
  suppressSelfEcho?: boolean;
  /** Upper bound of `topic+key` entries kept by the version guard (LRU eviction). Default 50000. */
  maxTrackedKeys?: number;
  now?: () => number;
  autoStart?: boolean;
  onFlush?: (batch: CoalescedBatch) => void;
}
