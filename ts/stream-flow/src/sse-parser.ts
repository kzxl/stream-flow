export interface SseEvent {
  event: string;
  data: string;
  id: string;
}

/** Incremental WHATWG EventSource stream parser; feed decoded text chunks via `push`. */
export class SseLineParser {
  lastEventId = "";
  #buf = "";
  #cr = false;
  #data: string[] = [];
  #event = "";
  #onEvent: (e: SseEvent) => void;
  #onComment: ((text: string) => void) | undefined;

  constructor(onEvent: (e: SseEvent) => void, onComment?: (text: string) => void) {
    this.#onEvent = onEvent;
    this.#onComment = onComment;
  }

  push(chunk: string): void {
    let s = this.#buf + chunk, i = 0, m: RegExpExecArray | null;
    // A lone "\r" ended the previous chunk: a leading "\n" belongs to the same terminator.
    if (this.#cr && s[0] === "\n") s = s.slice(1);
    const re = /\r\n|\r|\n/g;
    while ((m = re.exec(s))) {
      this.#line(s.slice(i, m.index));
      i = re.lastIndex;
    }
    this.#cr = i > 0 && i === s.length && s[i - 1] === "\r";
    this.#buf = s.slice(i);
  }

  #line(l: string): void {
    if (!l) {
      if (this.#data.length) this.#onEvent({ event: this.#event || "message", data: this.#data.join("\n"), id: this.lastEventId });
      this.#data = [];
      this.#event = "";
      return;
    }
    const c = l.indexOf(":");
    let v = c < 0 ? "" : l.slice(c + 1);
    if (v[0] === " ") v = v.slice(1);
    if (!c) return this.#onComment?.(v);
    const f = c < 0 ? l : l.slice(0, c);
    if (f === "data") this.#data.push(v);
    else if (f === "event") this.#event = v;
    else if (f === "id" && !v.includes("\0")) this.lastEventId = v;
  }
}
