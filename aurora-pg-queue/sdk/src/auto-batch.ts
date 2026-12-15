import { laneParam, type LaneId } from './lane.js';
import { uuidParam } from './arrays.js';

export interface AutoBatchOptions {
  /** Flush after this many events sharing the same publishing API, lane and TTL. */
  readonly maxItems?: number;
  /** Timer from the first event, not reset by later events. */
  readonly maxWaitMs?: number;
  /** Body array bytes per request (before compression for events). A larger single event is sent alone. */
  readonly maxBytes?: number;
  /** Includes in-flight batches. New submissions reject at either bound. */
  readonly maxPending?: number;
  readonly maxPendingBytes?: number;
}

type Kind = 's1' | 'event' | 'text' | 'scheduled';
export interface Batch {
  kind: Kind;
  lane: LaneId;
  ttl: string | null;
  ids: string[];
  types?: string[];
  dates?: (Date | null)[];
  bodies: Buffer;
}
interface Bucket extends Batch {
  key: string;
  size: number;
  bytes: number;
  unique: Set<string>;
  timer?: NodeJS.Timeout;
  callbacks: { resolve(v: boolean): void; reject(e: unknown): void }[];
}

const HEADER = 20;
const MAX_ARRAY = 0x3fffffff;
function bound(n: number, max: number, name: string): number {
  if (!Number.isSafeInteger(n) || n < 1 || n > max) throw new RangeError('Invalid autoBatch.' + name);
  return n;
}

export function validateMask(mask: boolean[], count: number): void {
  if (!Array.isArray(mask) || mask.length !== count) throw new Error('Invalid queue insert result length');
  for (const value of mask) {
    if (typeof value !== 'boolean') throw new Error('Invalid per-item insert result');
  }
}

/** Snapshot directly into PostgreSQL array_send format. */
export class AutoBatcher {
  private readonly items: number;
  private readonly wait: number;
  private readonly bytes: number;
  private readonly maxPending: number;
  private readonly maxPendingBytes: number;
  private pending = 0;
  private pendingBytes = 0;
  private closed = false;
  private buckets = new Map<string, Bucket>();
  private sends = new Set<Promise<void>>();

  constructor(options: AutoBatchOptions, private readonly send: (batch: Batch) => Promise<boolean[]>,
              private readonly pack = false) {
    this.items = bound(options.maxItems ?? 64, 1000, 'maxItems');
    this.wait = bound(options.maxWaitMs ?? 2, 2147483647, 'maxWaitMs');
    this.bytes = bound(options.maxBytes ?? 1048576, MAX_ARRAY - HEADER, 'maxBytes');
    this.maxPending = bound(options.maxPending ?? 8192, 1000000, 'maxPending');
    this.maxPendingBytes = bound(options.maxPendingBytes ?? 67108864, Number.MAX_SAFE_INTEGER, 'maxPendingBytes');
    if (this.maxPending < this.items) throw new RangeError('autoBatch.maxPending must cover maxItems');
  }

  push(kind: Kind, lane: LaneId, uuid: string, body: Buffer | string, at: Date | null,
       ttl: string | null, type?: string): Promise<boolean> {
    if (this.closed) throw new Error('Queue closed');
    const id = uuidParam(uuid).toLowerCase();
    if (at !== null && (!(at instanceof Date) || !Number.isFinite(at.getTime()))) throw new TypeError('Expected valid Date');
    const key = kind + '/' + laneParam(lane) + '/' + (ttl ?? '') +
      (this.pack && kind === 'event' ? '/' + type + '/' + (at?.getTime() ?? '') : '');
    if (kind === 'scheduled' && !at) throw new TypeError('Expected valid Date');
    if (typeof body === 'string' && body.includes('\0')) throw new TypeError('Expected text without NUL');
    const length = typeof body === 'string' ? Buffer.byteLength(body) : body.length;
    const charge = length + 24 + (type ? type.length + 4 : 0) + (at ? 12 : 0);
    if (this.pending >= this.maxPending || this.pendingBytes + charge > this.maxPendingBytes ||
        length + HEADER + 4 > MAX_ARRAY) throw new RangeError('Auto batch capacity exceeded');

    let bucket = this.buckets.get(key);
    // Repeated IDs need separate statements and independent results.
    if (bucket && (bucket.unique.has(id) || bucket.size - HEADER + 4 + length > this.bytes)) {
      this.dispatch(bucket);
      bucket = undefined;
    }
    if (!bucket) {
      const bodies = Buffer.allocUnsafe(Math.max(HEADER + length + 4, Math.min(this.bytes + HEADER, 1024)));
      bodies.writeInt32BE(1, 0);
      bodies.writeInt32BE(0, 4);
      bodies.writeInt32BE(kind === 'text' ? 25 : 17, 8);
      bodies.writeInt32BE(1, 16);
      bucket = { kind, lane, ttl, key, bodies, ids: [], size: HEADER, bytes: 0,
        unique: new Set(), callbacks: [] };
      this.buckets.set(key, bucket);
    }
    const b = bucket;
    const next = b.size + length + 4;
    if (b.bodies.length < next) {
      const larger = Buffer.allocUnsafe(Math.min(this.bytes + HEADER, Math.max(next, b.bodies.length * 2)));
      b.bodies.copy(larger, 0, 0, b.size);
      b.bodies = larger;
    }
    b.bodies.writeInt32BE(length, b.size);
    if (typeof body === 'string') b.bodies.write(body, b.size + 4, length, 'utf8');
    else b.bodies.set(body, b.size + 4);
    b.size = next;
    b.bytes += charge;
    b.unique.add(id);
    if (type !== undefined) (b.types ??= []).push(type);
    if (at && !b.dates) b.dates = new Array<Date | null>(b.ids.length).fill(null);
    b.dates?.push(at === null ? null : new Date(at.getTime()));
    b.ids.push(id);
    this.pending++;
    this.pendingBytes += charge;
    return new Promise<boolean>((resolve, reject) => {
      b.callbacks.push({ resolve, reject });
      if (b.ids.length === this.items || (this.pack && kind === 'event' && b.ids.length === 64) || next - HEADER >= this.bytes) this.dispatch(b);
      else b.timer ??= setTimeout(() => this.dispatch(b), this.wait);
    });
  }

  private dispatch(b: Bucket): void {
    this.buckets.delete(b.key);
    clearTimeout(b.timer);
    b.bodies.writeInt32BE(b.ids.length, 12);
    b.bodies = b.bodies.subarray(0, b.size);
    b.unique.clear();
    const send = this.commit(b);
    this.sends.add(send);
    const remove = () => { this.sends.delete(send); };
    void send.then(remove, remove);
  }

  private async commit(b: Bucket): Promise<void> {
    try {
      const mask = await this.send(b);
      validateMask(mask, b.ids.length);
      for (let i = 0; i < mask.length; i++) b.callbacks[i].resolve(mask[i]);
    } catch (error) {
      for (const cb of b.callbacks) cb.reject(error);
      throw error;
    } finally {
      this.pending -= b.ids.length;
      this.pendingBytes -= b.bytes;
    }
  }

  async flush(): Promise<void> {
    for (const b of this.buckets.values()) this.dispatch(b);
    const results = await Promise.allSettled(this.sends);
    const errors = results.filter(r => r.status === 'rejected');
    if (errors.length) throw new AggregateError(errors.map(r => r.reason), 'Automatic batch failed');
  }

  close(): Promise<void> {
    this.closed = true;
    return this.flush();
  }
}
