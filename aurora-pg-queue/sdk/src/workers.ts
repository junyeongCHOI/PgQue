// One controller per lane and per application process. No CloudWatch dependency.
const SHARDS = 16;

function bounds(min: number, max: number) {
  if (!Number.isInteger(min) || !Number.isInteger(max) || min < 1 || max > SHARDS || min > max) {
    throw new RangeError('Expected 1 <= min <= max <= 16');
  }
}

export function workersForCapacity(capacity: number, workersPerUnit = 1, min = 1, max = SHARDS): number {
  bounds(min, max);
  if (!Number.isFinite(capacity) || capacity < 0 || !Number.isFinite(workersPerUnit) || workersPerUnit <= 0) {
    throw new RangeError('Expected nonnegative capacity and positive workersPerUnit');
  }
  return Math.min(max, Math.max(min, Math.floor(capacity * workersPerUnit)));
}

/** Static ownership for independently launched workers. Keep the same width across processes. */
export function workerShards(workerId: number, workers: number): number[] {
  bounds(1, workers);
  if (!Number.isInteger(workerId) || workerId < 0 || workerId >= workers) {
    throw new RangeError('Worker ID must be in [0, workers)');
  }
  const result: number[] = [];
  for (let shard = workerId; shard < SHARDS; shard += workers) result.push(shard);
  return result;
}

export interface WorkerOptions {
  min?: number;
  max?: number;
  initial?: number;
  /** Calibrate for the chosen signal. There is no fixed ACU to vCPU conversion. */
  workersPerUnit?: number;
  /** Target mean duration of a nonempty callback, including its ACK. */
  targetLatencyMs?: number;
}

export interface WorkerLoad {
  /** Latest writer capacity or configured CPU budget for this pool. */
  capacity?: number;
  /** Currently eligible backlog. Exclude future reservations. */
  backlog?: number;
}

export interface WorkerSample extends WorkerLoad {
  elapsedMs: number;
  completed: number;
  /** Fraction of polls that returned work, in [0, 1]. */
  hitRatio: number;
  meanLatencyMs: number;
}

export class AdaptiveWorkers {
  readonly #min: number;
  readonly #max: number;
  readonly #factor: number;
  readonly #target: number;
  #width: number;
  #limit: number;
  #ceiling: number;
  #busy = 0;
  #idle = 0;
  #slow = 0;
  #settle = 0;
  #probe?: { from: number; baseline: number; rate: number; samples: number };

  constructor(options: WorkerOptions = {}) {
    const {min = 1, max = SHARDS, initial = min, workersPerUnit = 1, targetLatencyMs = 25} = options;
    bounds(min, max);
    bounds(min, initial);
    bounds(initial, max);
    workersForCapacity(1, workersPerUnit);
    if (!Number.isFinite(targetLatencyMs) || targetLatencyMs <= 0) throw new RangeError('Invalid target latency');
    this.#min = min;
    this.#max = this.#limit = this.#ceiling = max;
    this.#width = initial;
    this.#factor = workersPerUnit;
    this.#target = targetLatencyMs;
  }

  get concurrency(): number { return this.#width; }

  #resize(next: number) {
    this.#busy = this.#idle = this.#slow = 0;
    this.#settle = 1;
    this.#probe = undefined;
    return this.#width = next;
  }

  /** Evaluates complete observation windows. Decreases apply to new polls only. */
  update(sample: WorkerSample): number {
    const {elapsedMs, completed, hitRatio, meanLatencyMs, capacity, backlog} = sample;
    if (!Number.isFinite(elapsedMs) || elapsedMs <= 0 || !Number.isSafeInteger(completed) || completed < 0 ||
        !Number.isFinite(hitRatio) || hitRatio < 0 || hitRatio > 1 ||
        !Number.isFinite(meanLatencyMs) || meanLatencyMs < 0 ||
        (backlog !== undefined && (!Number.isSafeInteger(backlog) || backlog < 0))) {
      throw new RangeError('Invalid worker sample');
    }
    if (capacity !== undefined) {
      const limit = workersForCapacity(capacity, this.#factor, this.#min, this.#max);
      if (this.#limit !== limit) {
        this.#limit = this.#ceiling = limit;
        this.#probe = undefined;
        this.#busy = 0;
        if (this.#width > limit) return this.#resize(limit);
      }
    }
    if (this.#settle > 0) {
      this.#settle--;
      return this.#width;
    }
    const rate = completed * 1000 / elapsedMs;
    const busy = completed > 0 && (backlog === undefined ? hitRatio >= 0.7 : backlog > this.#width);
    const idle = backlog === undefined ? hitRatio < 0.1 : backlog === 0 && hitRatio < 0.4;
    this.#idle = idle ? this.#idle + 1 : 0;
    this.#slow = meanLatencyMs > this.#target * 1.25 ? this.#slow + 1 : 0;
    if (this.#idle >= 3) {
      this.#ceiling = this.#limit;
      return this.#resize(Math.max(this.#min, Math.floor(this.#width / 2)));
    }
    if (this.#slow >= 2 && this.#width > this.#min) {
      this.#ceiling = this.#width - 1;
      return this.#resize(Math.max(this.#min, Math.floor(this.#width * 0.75)));
    }
    // Only keep added concurrency if two busy samples show a measurable gain.
    // A failed probe is not retried until capacity changes or demand subsides.
    if (this.#probe && busy) {
      const probe = this.#probe;
      probe.rate += rate;
      if (++probe.samples === 2) {
        this.#probe = undefined;
        if (probe.rate / 2 < probe.baseline * 1.05) {
          this.#ceiling = probe.from;
          return this.#resize(probe.from);
        }
      }
      return this.#width;
    }
    if (!busy) this.#probe = undefined;
    this.#busy = busy && meanLatencyMs <= this.#target ? this.#busy + 1 : 0;
    if (this.#busy >= 2 && this.#width < this.#ceiling) {
      const from = this.#width;
      this.#resize(Math.min(this.#ceiling, from + Math.ceil(from / 2)));
      this.#probe = {from, baseline: rate, rate: 0, samples: 0};
    }
    return this.#width;
  }
}

export interface WorkerPoolOptions extends WorkerOptions {
  signal?: AbortSignal;
  intervalMs?: number;
  idleMs?: number;
  /** Supply cached measurements. Called once per interval, outside the polling path. */
  readLoad?: () => WorkerLoad | Promise<WorkerLoad>;
  onSample?: (sample: WorkerSample, concurrency: number) => void | Promise<void>;
}

/**
 * Poll one shard per callback and return the number completed (zero for empty).
 * Never replays failed callbacks. Abort or error stops new admissions first.
 * All in-flight callbacks and measurements settle before this promise settles.
 */
export async function runWorkers(
  handle: (shard: number) => Promise<number>, options: WorkerPoolOptions = {}
): Promise<void> {
  const {signal, intervalMs = 1000, idleMs = 25, readLoad, onSample} = options;
  for (const delay of [intervalMs, idleMs]) {
    if (!Number.isInteger(delay) || delay < 1 || delay > 2147483647) throw new RangeError('Invalid worker timer');
  }
  const controller = new AdaptiveWorkers(options);
  if (signal?.aborted) return;
  const ready = new Float64Array(SHARDS);
  let cursor = 0, inFlight = 0, measuring = false, stopped = false;
  let polls = 0, hits = 0, latency = 0, completed = 0, start = performance.now();
  let idleTimer: NodeJS.Timeout | undefined, tickTimer: NodeJS.Timeout | undefined;
  let pumpQueued = false;
  const errors: unknown[] = [];
  await new Promise<void>(resolve => {
    function finish() {
      if (stopped && !inFlight && !measuring) resolve();
    }
    function stop() {
      stopped = true;
      clearTimeout(idleTimer);
      clearTimeout(tickTimer);
      signal?.removeEventListener('abort', stop);
      finish();
    }
    function fail(error: unknown) {
      errors.push(error);
      stop();
    }
    async function tick() {
      measuring = true;
      try {
        const load = await readLoad?.();
        if (stopped) return;
        const now = performance.now();
        const sample: WorkerSample = {
          capacity: load?.capacity, backlog: load?.backlog,
          elapsedMs: Math.max(0.001, now - start), completed,
          hitRatio: polls ? hits / polls : 0, meanLatencyMs: hits ? latency / hits : 0,
        };
        start = now;
        polls = hits = latency = completed = 0;
        const concurrency = controller.update(sample);
        await onSample?.(sample, concurrency);
        if (!stopped) {
          tickTimer = setTimeout(tick, intervalMs);
          pump();
        }
      } catch (error) { fail(error); }
      finally { measuring = false; finish(); }
    }
    async function poll(shard: number, since: number) {
      try {
        const n = await handle(shard);
        if (!Number.isSafeInteger(n) || n < 0) throw new RangeError('Expected a nonnegative completion count');
        const now = performance.now();
        polls++;
        if (n > 0) {
          completed += n;
          hits++;
          latency += now - since;
        }
        ready[shard] = n ? 0 : now + idleMs;
      } catch (error) { fail(error); }
      finally {
        inFlight--;
        if (!stopped && !pumpQueued) {
          // Yield to timers, including when user code resolves synchronously.
          pumpQueued = true;
          setImmediate(pump);
        }
        finish();
      }
    }
    function pump() {
      pumpQueued = false;
      if (stopped) return;
      clearTimeout(idleTimer);
      const now = performance.now();
      let wake = Infinity;
      // Round robin over unlocked shards. A slow callback holds only its own shard.
      for (let i = 0; i < SHARDS && inFlight < controller.concurrency && !stopped; i++) {
        const shard = cursor;
        cursor = (cursor + 1) % SHARDS;
        if (ready[shard] > now) {
          wake = Math.min(wake, ready[shard]);
          continue;
        }
        ready[shard] = Infinity;
        inFlight++;
        void poll(shard, now);
      }
      if (!stopped && inFlight < controller.concurrency && Number.isFinite(wake)) {
        idleTimer = setTimeout(pump, Math.max(1, Math.ceil(wake - now)));
      }
    }
    signal?.addEventListener('abort', stop, {once:true});
    tickTimer = setTimeout(tick, intervalMs);
    pump();
  });
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, 'Worker pool stopped');
}
