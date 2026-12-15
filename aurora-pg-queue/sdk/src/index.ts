import { EventFrames } from './frames.js';
import { AutoBatcher, validateMask, type AutoBatchOptions, type Batch } from './auto-batch.js';
import { PayloadCodec, type CompressionOptions } from './codec.js';
export { PayloadCodec, type CompressionOptions } from './codec.js';
export type { AutoBatchOptions } from './auto-batch.js';
import { laneParam, readLane } from './lane.js';
import type { LaneId, LanePage } from './lane.js';
export type { LaneId, LanePage } from './lane.js';
import { turnTypes } from './s1-types.js';
import { Pipeline } from './pipeline.js';
export * from './workers.js';
export * from './aurora.js';
import { setTimeout as sleep } from 'node:timers/promises';
import pg from 'pg';
import { byteaArray, checkIndex, decodeBlock, decodeScheduledBlock, decodeSolo, eventTimestamps, textArray, timestamp, timestampArray, uuidArray, uuidParam } from './arrays.js';
import type { Block, ScheduledBlock } from './arrays.js';
import { BufferedLane } from './buffered.js';
import type { BufferedOptions } from './buffered.js';
import { groupKey, groupRate, groupState, rateParams } from './groups.js';
import type { GroupHibernation, GroupInfo, GroupKey, GroupMaintenance, GroupPhase, GroupState, LanePhase } from './groups.js';

import { consumerArgs, consumerName, deadLetter, deliveredEvent, eventFilters, eventLimit, eventType,
  eventUuids, failureReason, eventBatch } from './events.js';
import type { ConsumeEventOptions, ConsumerGroupOptions, DeadLetter, DeadLetterRow, DeliveredEvent,
  DeliveryRow, EventToPublish } from './events.js';
export type { ConsumeEventOptions, ConsumerGroupOptions, DeadLetter, DeliveredEvent, EventToPublish } from './events.js';
export type { Block, ScheduledBlock } from './arrays.js';
export type { BufferedLane, BufferedOptions, Handler } from './buffered.js';
export type { GroupHibernation, GroupInfo, GroupKey, GroupMaintenance, GroupPhase, GroupState, LanePhase } from './groups.js';

export interface Ticket {
  readonly eventId: string;
  readonly receipt: string;
}

export interface Message extends Ticket {
  readonly payload: string;
  readonly expiresAt: Date | null;
  readonly ackDueAt: Date;
}

export interface Turn {
  readonly acknowledged: boolean;
  readonly message: Message | null;
}

export interface OneMessage extends Ticket {
  readonly payload: Buffer;
  readonly scheduledAt: Date | null;
  readonly expiresAt: Date | null;
  readonly ackDueAt: Date;
}

export interface OneTurn {
  readonly acknowledged: boolean;
  readonly message: OneMessage | null;
}

export interface ScheduledTurn {
  /** True only when this call newly acknowledged the previous range. */
  readonly acknowledged: boolean;
  readonly group: ScheduledBlock | null;
}

export interface ShardBlock extends Block {
  readonly scheduledAt: Date | null;
  readonly shard: number;
  eventId(index: number): string | null;
}

export interface ShardOptions {
  scheduled?: boolean;
  buffered?: boolean;
  limit?: number;
  timeoutMs?: number;
}

// Claim-to-ACK deadline. Connection and query timeouts are independent.
const DEFAULT_ACK_TIMEOUT_MS = 15 * 60_000;
const DEFAULT_ACK_INTERVAL = DEFAULT_ACK_TIMEOUT_MS + ' ms';

const publishing = new Set([
  'aq_publish_events', 'aq_publish_frame', 'aq_publish_frames', 'aq_publish_encoded_events', 'aq_publish_events_mask', 'aq_s1_put_batch', 'aq_enqueue_once_mask',
  'aq_scheduled_mask', 'aq_scheduled_times_mask',
  'aq_solo_put','aq_enqueue_once','aq_enqueue_once_batch','aq_enqueue_block','aq_enqueue_buffered',
  'aq_solo_send_at','aq_send_at','aq_send_at_batch','aq_send_at_times','aq_send_at_block','aq_buffered_at',
]);

export interface QueueOptions extends Omit<pg.PoolConfig, 'onConnect' | 'Client' | 'types'> {
  /** Use the opt-in single-message SQL functions shipped with 0.3.0. */
  fastSingle?: boolean;
  /** Automatic microbatching (64 items or 2 ms by default) for putOne, enqueue, sendAt and publishEvent. */
  autoBatch?: boolean | AutoBatchOptions;
  /** Default 'pack' for matching events. True compresses each body independently.
   * 'decode' only reads compressed data. False disables the codec in both directions. */
  compression?: boolean | (CompressionOptions & { mode?: 'individual' | 'pack' }) | 'decode' | 'pack';
  /** Optional producer-only PostgreSQL pipeline. Each operation has its own Sync. */
  pipelineDepth?: number;
  pipelineConnections?: number;
  onIdleError?: (error: Error) => void;
}

type MessageRow = [string, string, string, Date | null, Date];
type OneRow =
  | [boolean, null, null, null, null, null, null, null]
  | [boolean, string, string, Buffer, Date | null, Date | null, Date, string | null];
type BlockRow = [string, number, string, number, Buffer, Date | null, Date];
type ScheduledRow = [...BlockRow, Date, number];

export interface ScheduledWaitOptions {
  limit?: number;
  timeoutMs?: number;
  /** True for per-event UUIDs, false for sendAtBlock. */
  buffered?: boolean;
  /** Omit to consume any shard, otherwise 0..15. */
  shard?: number;
  /** Only caps idle sleep. Database and handler time are separate. */
  maxPollMs?: number;
  signal?: AbortSignal;
}

function shardKey(shard?: number): number | null {
  if (shard === undefined) return null;
  if (!Number.isInteger(shard) || shard < 0 || shard > 15) throw new RangeError('Expected shard 0..15');
  return shard;
}

function checkPoll(ms: number): void {
  if (!Number.isInteger(ms) || ms < 1 || ms > 1000) throw new RangeError('Expected maxPollMs 1..1000');
}

function message([eventId, receipt, payload, expiresAt, ackDueAt]: MessageRow, codec?: PayloadCodec): Message {
  if (codec) payload = codec.decodeText(payload);
  return { eventId, receipt, payload, expiresAt, ackDueAt };
}

function duration(ms: number): string {
  if (!Number.isSafeInteger(ms) || ms < 1) throw new RangeError('Expected positive integer milliseconds');
  return ms + ' ms';
}

function ttl(ms?: number): string | null {
  return ms === undefined ? null : duration(ms);
}

function pairs(count: number, other: number): void {
  if (count !== other || count < 1 || count > 10000) throw new RangeError('Expected 1..10000 pairs');
}

export interface ProcessEventsOptions extends ConsumeEventOptions {
  /** Maximum number of committed deliveries claimed by this call. */
  readonly limit?: number;
  /** Maximum handlers running in parallel within this batch. */
  readonly concurrency?: number;
}

/** One autocommit statement per SQL request. Auto batching combines compatible producer calls. */
export class Queue {
  readonly #fastSingle: boolean;
  readonly #auto?: AutoBatcher;
  readonly #encoder?: PayloadCodec;
  readonly #frames?: EventFrames;
  readonly #pack: boolean;
  readonly #decoder?: PayloadCodec;
  readonly #pool: pg.Pool;
  readonly #pipeline?: Pipeline;
  readonly #hints = new WeakMap<Ticket, string>();
  readonly #channels = new Set<BufferedLane>();
  readonly #processing = new Set<Promise<number>>();
  #closing?: Promise<void>;

  constructor({ onIdleError, autoBatch = true, compression = 'pack', fastSingle = false, pipelineDepth = 1, pipelineConnections = 1,
                ...options }: QueueOptions = {}) {
    if (!Number.isInteger(pipelineDepth) || pipelineDepth < 1 || pipelineDepth > 64 ||
        !Number.isInteger(pipelineConnections) || pipelineConnections < 1 || pipelineConnections > 32 ||
        (pipelineDepth > 1 && pipelineConnections >= (options.max ?? 10))) {
      throw new RangeError('Pipeline requires depth 1..64, 1..32 connections and a free pool slot');
    }
    if (typeof fastSingle !== 'boolean') throw new TypeError('Expected boolean fastSingle');
    if (typeof autoBatch !== 'boolean' && (!autoBatch || typeof autoBatch !== 'object' || Array.isArray(autoBatch))) {
      throw new TypeError('Expected autoBatch boolean or options');
    }
    const mode = typeof compression === 'object' ? compression?.mode : undefined;
    if (mode !== undefined && mode !== 'individual' && mode !== 'pack') throw new TypeError('Invalid compression mode');
    this.#pack = compression === 'pack' || mode === 'pack';
    if (autoBatch) this.#auto = new AutoBatcher(autoBatch === true ? {} : autoBatch, b => this.commitBatch(b), this.#pack);
    if (compression !== false) {
      const settings = compression === true || compression === 'decode' || compression === 'pack' ? {} : compression;
      this.#decoder = new PayloadCodec(settings);
      this.#frames = new EventFrames(this.#decoder, settings);
      if (compression !== 'decode') this.#encoder = this.#decoder;
    }
    this.#fastSingle = fastSingle;
    this.#pool = new pg.Pool({ keepAlive: true, ...options, client_encoding: 'UTF8' });
    if (pipelineDepth > 1) this.#pipeline = new Pipeline(this.#pool, pipelineDepth, pipelineConnections);
    this.#pool.on('error', onIdleError ?? ((error) => process.emitWarning(error)));
  }

  close(): Promise<void> {
    this.#closing ??= this.drain();
    return this.#closing;
  }

  private async drain(): Promise<void> {
    const drains = Array.from(this.#channels, channel => channel.close());
    if (this.#auto) drains.push(this.#auto.close());
    const channels = await Promise.allSettled([...drains, ...this.#processing]);
    try {
      if (this.#pipeline) await this.#pipeline.close();
    } finally {
      await this.#pool.end();
    }
    for (const result of channels) {
      if (result.status === 'rejected') throw result.reason;
    }
  }

  /** Flush all automatic and explicit producer buffers accepted so far. */
  async flush(): Promise<void> {
    const pending = Array.from(this.#channels, c => c.flush());
    if (this.#auto) pending.push(this.#auto.flush());
    const results = await Promise.allSettled(pending);
    const errors = results.filter(r => r.status === 'rejected');
    if (errors.length) throw new AggregateError(errors.map(r => r.reason), 'Queue flush failed');
  }

  private async commitBatch(b: Batch): Promise<boolean[]> {
    const ids = uuidArray(b.ids);
    switch (b.kind) {
      case 'event':
        if (this.#encoder) return this.#frames!.publish(b, ids, this.#pack,
          (name, text, args) => this.scalar<boolean[]>(name, text, args));
        return this.scalar('aq_publish_events_mask',
          'SELECT aq.publish_events_mask($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6)',
          [b.lane, ids, textArray(b.types!), b.bodies, b.dates ? eventTimestamps(b.dates) : null, b.ttl]);
      case 's1':
        return this.scalar('aq_s1_put_batch',
          'SELECT aq.s1_put_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz[],$5)',
          [b.lane, ids, b.bodies, b.dates ? eventTimestamps(b.dates) : null, b.ttl]);
      case 'text':
        return this.scalar('aq_enqueue_once_mask',
          'SELECT aq.enqueue_once_mask($1,$2::uuid[],$3::text[],$4)',
          [b.lane, ids, b.bodies, b.ttl]);
      case 'scheduled': {
        const dates = b.dates as Date[];
        const shared = dates.every(v => v.getTime() === dates[0].getTime());
        const positions = await this.scalar<number[]>(shared ? 'aq_scheduled_mask' : 'aq_scheduled_times_mask',
          shared ? 'SELECT aq.send_at_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz,$5)'
            : 'SELECT aq.send_at_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz[],$5)',
          [b.lane, ids, b.bodies, shared ? timestamp(dates[0]) : timestampArray(dates), b.ttl]);
        const result = new Array<boolean>(dates.length).fill(false);
        for (const pos of positions) {
          if (!Number.isInteger(pos) || pos < 1 || pos > dates.length || result[pos - 1]) {
            throw new Error('Invalid schedule insertion result');
          }
          result[pos - 1] = true;
        }
        return result;
      }
    }
  }

  private bodies(values: readonly Buffer[]): Buffer {
    if (values.length < 1 || values.length > 1000) throw new RangeError('Expected 1..1000 bodies');
    const codec = this.#encoder;
    return byteaArray(codec ? values.map(value => codec.encode(value)) : values);
  }

  /** Blocks stay lazy. A partial receiver decodes only bodies it touches. */
  private decoded<T extends Block>(block: T): T {
    const codec = this.#decoder;
    if (!codec) return block;
    const raw = block.body;
    const cache = new Array<Buffer>(block.count);
    block.body = (i: number) => {
      checkIndex(i, block.count);
      return cache[i] ??= codec.decode(raw(i));
    };
    return block;
  }

  /** Opt-in buffered mode. Each event still uses its original stable UUID. */
  buffered(lane: LaneId, options: BufferedOptions = {}): BufferedLane {
    return this.makeBuffered(lane, options);
  }

  /** Shared publication time only. process() receives any due UUID group on this lane. */
  bufferedAt(lane: LaneId, at: Date, options: BufferedOptions = {}): BufferedLane {
    return this.makeBuffered(lane, options, timestamp(at));
  }

  private makeBuffered(lane: LaneId, options: BufferedOptions, at?: Buffer): BufferedLane {
    if (this.#closing) throw new Error('Queue closed');
    laneParam(lane);
    const lifetime = ttl(options.ttlMs);
    const timeout = duration(options.timeoutMs ?? DEFAULT_ACK_TIMEOUT_MS);
    const channel: BufferedLane = new BufferedLane({
      send: (ids, bodies) => at
        ? this.scalar<number[]>('aq_buffered_at',
          'SELECT aq.send_at_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz,$5)',
          [lane, uuidArray(ids), this.bodies(bodies), at, lifetime])
        : this.scalar<number[]>('aq_enqueue_buffered',
          'SELECT aq.enqueue_buffered($1,$2::uuid[],$3::bytea[],$4)',
          [lane, uuidArray(ids), this.bodies(bodies), lifetime]),
      receive: async (limit) => {
        if (at) {
          const [row] = await this.scheduledRows(lane, limit, timeout, true);
          // BufferedLane handles the UUID prefix and per-event acknowledgments.
          return row ? decodeBlock(row[0], row[1], row[2], row[3], row[4], row[5], row[6]) : null;
        }
        const rows = await this.rows<BlockRow>('aq_consume_buffered',
          'SELECT block_id, first_offset, receipt, item_count, data, expires_at, ack_due_at FROM aq.consume_buffered($1,$2,$3)',
          [lane, limit, timeout]);
        return rows.length ? decodeBlock(...rows[0]) : null;
      },
      ackBlock: (block) => this.ackBlock(block),
      ackItem: (block, index) => this.ackItem(block, index),
      failItem: (block, index, error) => this.failItem(block, index, error),
      decode: this.#decoder ? value => this.#decoder!.decode(value) : undefined,
      detach: () => { this.#channels.delete(channel); },
    }, options);
    this.#channels.add(channel);
    return channel;
  }

  private async rows<T extends unknown[]>(name: string, text: string, values: unknown[]): Promise<T[]> {
    if (this.#pipeline && publishing.has(name)) return this.#pipeline.rows<T>(name, text, values);
    const result = await this.#pool.query<T>({ name, text, values, rowMode: 'array',
      types: name === 'aq_s1_turn' || name === 'aq_consume_events' || name === 'aq_consumer_dead_letters' ||
        name === 'aq_consume_events_wire' || name === 'aq_consumer_dead_letters_wire'
        ? turnTypes : undefined });
    return result.rows;
  }

  private async scalar<T>(name: string, text: string, values: unknown[]): Promise<T> {
    const rows = await this.rows<[T]>(name, text, values);
    return rows[0][0];
  }

  /** Group administration runs on the regular pool, outside the producer pipeline. */
  async createGroup(key: GroupKey, capacity: number | bigint | null = null, windowSeconds = 1): Promise<void> {
    await this.rows('aq_create_group', 'SELECT aq.create_group($1,$2,$3)',
      groupRate(key, capacity, windowSeconds));
  }

  /** Capacity counts messages across all attached lanes. Null removes the cap. */
  async setGroupRate(key: GroupKey, capacity: number | bigint | null, windowSeconds = 1): Promise<void> {
    await this.rows('aq_set_group_rate', 'SELECT aq.set_group_rate($1,$2,$3)',
      groupRate(key, capacity, windowSeconds));
  }

  /** Permits per refill on the 16 shared slots for single-group lanes. Zero disables preallocation. */
  async configureGroupScale(key: GroupKey, quantum: number): Promise<void> {
    if (!Number.isInteger(quantum) || quantum < 0 || quantum > 65536) {
      throw new RangeError('Expected a group quantum of 0..65536 whole messages');
    }
    await this.rows('aq_configure_group_scale', 'SELECT aq.configure_group_scale($1,$2)',
      [groupKey(key), quantum]);
  }

  /** CANCELLED is final. Use STOPPED for a reversible halt to publishing and claims. */
  async setGroupState(key: GroupKey, state: GroupState): Promise<void> {
    await this.rows('aq_set_group_state', 'SELECT aq.set_group_state($1,$2)', [groupKey(key), groupState(state)]);
  }

  /** Keep accepting publications and acknowledgments, suspend new claims. */
  async pauseGroup(key: GroupKey): Promise<void> {
    await this.rows('aq_pause_group', 'SELECT aq.pause_group($1)', [groupKey(key)]);
  }

  async resumeGroup(key: GroupKey): Promise<void> {
    await this.rows('aq_resume_group', 'SELECT aq.resume_group($1)', [groupKey(key)]);
  }

  /** Null disables hibernation. Zero makes a paused group eligible on the next maintenance pass. */
  async setGroupHibernation(key: GroupKey, afterSeconds: number | null = 3600): Promise<void> {
    if (afterSeconds !== null && (!Number.isInteger(afterSeconds) || afterSeconds < 0 || afterSeconds > 2147483647)) {
      throw new RangeError('Expected a hibernation delay of 0..2147483647 whole seconds or null');
    }
    await this.rows('aq_set_group_hibernation', 'SELECT aq.set_group_hibernation($1,$2::interval)',
      [groupKey(key), afterSeconds === null ? null : afterSeconds + ' seconds']);
  }

  /** Read the DB clock deadlines and observed phase, or null for an unknown group. */
  async groupHibernation(key: GroupKey): Promise<GroupHibernation | null> {
    const [row] = await this.rows<[GroupKey, GroupState, number | null, Date | null, Date | null,
      GroupPhase, string, string, string]>('aq_group_hibernation',
      'SELECT group_key,state,after_seconds,paused_at,due_at,phase,lanes::text,sleeping::text,pending::text ' +
      'FROM aq.group_hibernation WHERE group_key=$1', [groupKey(key)]);
    return row ? {
      groupKey: row[0], state: row[1], afterSeconds: row[2], pausedAt: row[3], dueAt: row[4], phase: row[5],
      lanes: BigInt(row[6]), sleeping: BigInt(row[7]), pending: BigInt(row[8]),
    } : null;
  }

  /** Run one bounded SQL step across the database. No background task is started. */
  async maintainGroups(limit = 1000): Promise<GroupMaintenance | null> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 10000) {
      throw new RangeError('Expected a maintenance limit of 1..10000 rows');
    }
    const [row] = await this.rows<[string, LanePhase, number]>('aq_maintain_groups',
      'SELECT lane_id::text,phase,changed FROM aq.maintain_groups($1)', [limit]);
    return row ? { laneId: readLane(row[0]), phase: row[1], changed: row[2] } : null;
  }

  async attachGroup(lane: LaneId, key: GroupKey): Promise<void> {
    await this.rows('aq_attach_group', 'SELECT aq.attach_group($1,$2)', [laneParam(lane), groupKey(key)]);
  }

  async detachGroup(lane: LaneId, key: GroupKey): Promise<void> {
    await this.rows('aq_detach_group', 'SELECT aq.detach_group($1,$2)', [laneParam(lane), groupKey(key)]);
  }

  /** Atomically replace all group memberships. Pass [] to clear them. */
  async setLaneGroups(lane: LaneId, keys: readonly GroupKey[]): Promise<void> {
    if (!Array.isArray(keys)) throw new TypeError('Expected an array of group keys');
    await this.rows('aq_set_lane_groups', 'SELECT aq.set_lane_groups($1,$2::text[])',
      [laneParam(lane), Array.from(keys, groupKey)]);
  }

  async groupInfo(key: GroupKey): Promise<GroupInfo | null> {
    const [row] = await this.rows<[GroupKey, GroupState, string | null, number, string, Date | null]>('aq_group_info',
      'SELECT group_key,state,capacity::text,window_seconds,used::text,hold_until FROM aq.group_info WHERE group_key=$1',
      [groupKey(key)]);
    return row ? { groupKey: row[0], state: row[1], capacity: row[2] === null ? null : BigInt(row[2]),
      windowSeconds: row[3], used: BigInt(row[4]), holdUntil: row[5] } : null;
  }

  async laneGroups(lane: LaneId): Promise<GroupKey[]> {
    const rows = await this.rows<[GroupKey]>('aq_lane_groups',
      'SELECT group_key FROM aq.group_members WHERE lane_id=$1 ORDER BY group_key', [laneParam(lane)]);
    return rows.map(([key]) => key);
  }

  /** Numeric order. Supply the last ID as page.after to continue without OFFSET. */
  async groupLanes(key: GroupKey, page?: LanePage): Promise<LaneId[]> {
    const select = 'SELECT g.lane_id::text FROM aq.group_members g WHERE g.group_key=$1';
    const order = ' ORDER BY g.lane_id';
    if (page !== undefined && (!Number.isInteger(page?.limit) || page.limit < 1 || page.limit > 10000)) {
      throw new RangeError('Expected a page limit of 1..10000 lanes');
    }
    const start = page?.after;
    const rows = page === undefined
      ? await this.rows<[string]>('aq_group_lanes', select + order, [groupKey(key)])
      : start === undefined
        ? await this.rows<[string]>('aq_group_first', select + order + ' LIMIT $2', [groupKey(key), page.limit])
        : await this.rows<[string]>('aq_group_after', select + ' AND g.lane_id>$2' + order + ' LIMIT $3',
            [groupKey(key), laneParam(start), page.limit]);
    return rows.map(([lane]) => readLane(lane));
  }

  /** Explicit subscription, independent of the queue's customer/channel/campaign quota groups. */
  async createConsumerGroup(lane: LaneId, group: string, options: ConsumerGroupOptions = {}): Promise<bigint> {
    return BigInt(await this.scalar<string>('aq_create_consumer_group',
      'SELECT aq.create_consumer_group($1,$2,$3::text[],$4,$5,$6,$7,$8,$9,$10)::text',
      consumerArgs(lane, group, options)));
  }

  /** Update the matching rules for subsequent publications only. */
  async setConsumerFilters(lane: LaneId, group: string, filters: readonly string[]): Promise<void> {
    await this.rows('aq_set_consumer_filters', 'SELECT aq.set_consumer_filters($1,$2,$3::text[])',
      [laneParam(lane), consumerName(group), eventFilters(filters)]);
  }

  async setConsumerRate(lane: LaneId, group: string, capacity: number | bigint | null,
                        windowSeconds = 1): Promise<void> {
    await this.rows('aq_set_consumer_rate', 'SELECT aq.set_consumer_rate($1,$2,$3,$4)',
      [laneParam(lane), consumerName(group), ...rateParams(capacity, windowSeconds)]);
  }

  async pauseConsumerGroup(lane: LaneId, group: string): Promise<void> {
    await this.rows('aq_pause_consumer_group', 'SELECT aq.pause_consumer_group($1,$2)',
      [laneParam(lane), consumerName(group)]);
  }

  async resumeConsumerGroup(lane: LaneId, group: string): Promise<void> {
    await this.rows('aq_resume_consumer_group', 'SELECT aq.resume_consumer_group($1,$2)',
      [laneParam(lane), consumerName(group)]);
  }

  /** Publish a shared event once, including all matching subscriptions, in a single commit. */
  async publishEvent(lane: LaneId, event: EventToPublish, ttlMs?: number): Promise<boolean> {
    const { eventId, type, payload, scheduledAt = null } = event;
    if (!Buffer.isBuffer(payload)) throw new TypeError('Expected a Buffer payload');
    this.#encoder?.checkSize(payload);
    if (this.#auto) return this.#auto.push('event', lane, eventId, payload, scheduledAt, ttl(ttlMs), eventType(type));
    if (this.#encoder) return (await this.publishEvents(lane, [event], ttlMs)) === 1;
    const name = 'aq_publish_event', text = 'SELECT aq.publish_event($1,$2,$3,$4,$5,$6)';
    const values = [laneParam(lane), uuidParam(eventId), eventType(type), payload,
      scheduledAt === null ? null : timestamp(scheduledAt), ttl(ttlMs)];
    // The pipeline snapshots only if the bind frame cannot be serialized now.
    if (this.#pipeline) return (await this.#pipeline.rows<[boolean]>(name, text, values, 3))[0][0];
    values[3] = Buffer.from(payload);
    return this.scalar(name, text, values);
  }

  /** One commit for 1..1000 events, optionally mixing immediate and scheduled delivery. */
  async publishEvents(lane: LaneId, events: readonly EventToPublish[], ttlMs?: number): Promise<number> {
    if (this.#closing) throw new Error('Queue closed');
    const batch = eventBatch(lane, events, ttl(ttlMs), this.#encoder);
    if (!this.#encoder) return this.scalar('aq_publish_events',
      'SELECT aq.publish_events($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6)',
      [batch.lane, uuidArray(batch.ids), textArray(batch.types!), batch.bodies,
        batch.dates ? eventTimestamps(batch.dates) : null, batch.ttl]);
    // A rolled-back frame can require a second statement. Drain both before close.
    const published = this.commitBatch(batch).then(mask => {
      validateMask(mask, batch.ids.length);
      return mask.reduce((count, added) => count + Number(added), 0);
    });
    return this.#pack && batch.ids.length > 1 ? this.track(published) : published;
  }

  private async deliveryRows(lane: LaneId, group: string, limit: number,
                             { scheduled = false, worker }: ConsumeEventOptions): Promise<DeliveryRow[]> {
    if (typeof scheduled !== 'boolean') throw new TypeError('Expected boolean scheduled');
    const rows = await this.rows<DeliveryRow>(this.#frames ? 'aq_consume_events_wire' : 'aq_consume_events',
      this.#frames ? 'SELECT * FROM aq.consume_events_wire($1,$2,$3,$4,$5)' : 'SELECT * FROM aq.consume_events($1,$2,$3,$4,$5)',
      [laneParam(lane), consumerName(group), eventLimit(limit), scheduled,
        worker === undefined ? null : consumerName(worker)]);
    this.#frames?.decode(rows, 8);
    return rows;
  }

  async consumeEvent(lane: LaneId, group: string, options: ConsumeEventOptions = {}): Promise<DeliveredEvent | null> {
    const [row] = await this.deliveryRows(lane, group, 1, options);
    return row ? deliveredEvent(row) : null;
  }

  async consumeEvents(lane: LaneId, group: string, limit: number,
                      options: ConsumeEventOptions = {}): Promise<DeliveredEvent[]> {
    return (await this.deliveryRows(lane, group, limit, options)).map(deliveredEvent);
  }

  /** Run one batch. A failed ACK never reruns a handler. */
  async processEvents(lane: LaneId, group: string, handler: (event: DeliveredEvent) => void | PromiseLike<void>,
                      options: ProcessEventsOptions = {}): Promise<number> {
    if (this.#closing) throw new Error('Queue closed');
    return this.track(this.processBatch(lane, group, handler, options));
  }

  private async track(processing: Promise<number>): Promise<number> {
    this.#processing.add(processing);
    try { return await processing; }
    finally { this.#processing.delete(processing); }
  }

  private async processBatch(lane: LaneId, group: string, handler: (event: DeliveredEvent) => void | PromiseLike<void>,
                             options: ProcessEventsOptions): Promise<number> {
    if (typeof handler !== 'function') throw new TypeError('Expected an event handler');
    const limit = eventLimit(options.limit ?? 64);
    const concurrency = eventLimit(options.concurrency ?? 1);
    const events = await this.consumeEvents(lane, group, limit, options);
    if (!events.length) return 0;
    const tickets = events.map(e => e.receipt);
    const rejected = new Map<string, string[]>();
    const errors: unknown[] = [];
    let next = 0;
    const work = async () => {
      while (next < events.length) {
        const i = next++;
        try {
          const result = handler(events[i]);
          if (result) await result;
        } catch (cause) {
          const message = typeof cause === 'string' ? cause : cause instanceof Error ? cause.message : '';
          const reason = String(message).slice(0, 512).replaceAll('\0','').trim() || 'Event handler failed';
          let failed = rejected.get(reason);
          if (!failed) rejected.set(reason, failed = []);
          failed.push(tickets[i]);
          tickets[i] = '';
          errors.push(new Error('Handler failed for ' + events[i].eventId, { cause }));
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(events.length, concurrency) }, work));
    // Preserve delivery order for the compact whole-batch ACK.
    const successes = rejected.size ? tickets.filter(Boolean) : tickets;
    if (successes.length) {
      try {
        if (await this.ackEvents(lane, group, successes) !== successes.length) {
          throw new Error('One or more event ACKs were rejected');
        }
      } catch (error) { errors.push(error); }
    }
    for (const [reason, receipts] of rejected) {
      try {
        if (await this.failEvents(lane, group, receipts, reason) !== receipts.length) {
          throw new Error('One or more event failure receipts were rejected');
        }
      } catch (error) { errors.push(error); }
    }
    if (errors.length) throw new AggregateError(errors, 'Consumer group processing failed');
    return events.length;
  }

  /** A stale receipt or one issued to another group cannot ACK an event. */
  async ackEvent(lane: LaneId, group: string, receipt: string): Promise<boolean> {
    return (await this.scalar<number>('aq_ack_event',
      'SELECT aq.ack_events($1,$2,ARRAY[$3::uuid])', [laneParam(lane), consumerName(group), uuidParam(receipt)])) === 1;
  }

  /** Number of valid receipts, including repeated ACKs while state is retained. */
  async ackEvents(lane: LaneId, group: string, receipts: readonly string[]): Promise<number> {
    return this.scalar('aq_ack_events', 'SELECT aq.ack_events($1,$2,$3::uuid[])',
      [laneParam(lane), consumerName(group), eventUuids(receipts)]);
  }

  async failEvent(lane: LaneId, group: string, receipt: string, error: string): Promise<boolean> {
    return (await this.scalar<number>('aq_fail_event', 'SELECT aq.fail_events($1,$2,ARRAY[$3::uuid],$4)',
      [laneParam(lane), consumerName(group), uuidParam(receipt), failureReason(error)])) === 1;
  }

  /** Report the same error for each receipt. SQL applies the configured retry policy. */
  async failEvents(lane: LaneId, group: string, receipts: readonly string[], error: string): Promise<number> {
    return this.scalar('aq_fail_events', 'SELECT aq.fail_events($1,$2,$3::uuid[],$4)',
      [laneParam(lane), consumerName(group), eventUuids(receipts), failureReason(error)]);
  }

  async deadLetters(lane: LaneId, group: string, limit = 100): Promise<DeadLetter[]> {
    const rows = await this.rows<DeadLetterRow>(this.#frames ? 'aq_consumer_dead_letters_wire' : 'aq_consumer_dead_letters',
      this.#frames ? 'SELECT * FROM aq.consumer_dead_letters_wire($1,$2,$3)' : 'SELECT * FROM aq.consumer_dead_letters($1,$2,$3)', [laneParam(lane), consumerName(group), eventLimit(limit)]);
    this.#frames?.decode(rows, 9);
    return rows.map(deadLetter);
  }

  /** Operator action. Redrive only this group's unexpired dead letter. */
  async redriveEvent(lane: LaneId, group: string, eventId: string): Promise<boolean> {
    return (await this.redriveEvents(lane, group, [eventId])) === 1;
  }

  async redriveEvents(lane: LaneId, group: string, eventIds: readonly string[]): Promise<number> {
    return this.scalar('aq_redrive_events', 'SELECT aq.redrive_events($1,$2,$3::uuid[])',
      [laneParam(lane), consumerName(group), eventUuids(eventIds)]);
  }

  /** Operator action. Permanently resolve this group's dead letter without another delivery. */
  async discardEvent(lane: LaneId, group: string, eventId: string): Promise<boolean> {
    return (await this.discardEvents(lane, group, [eventId])) === 1;
  }

  async discardEvents(lane: LaneId, group: string, eventIds: readonly string[]): Promise<number> {
    return this.scalar('aq_discard_events', 'SELECT aq.discard_events($1,$2,$3::uuid[])',
      [laneParam(lane), consumerName(group), eventUuids(eventIds)]);
  }

  /** Optional bounded database-wide step for installations without pg_cron. */
  async maintainConsumerEvents(limit = 5000): Promise<number> {
    if (!Number.isInteger(limit) || limit < 1 || limit > 50000) {
      throw new RangeError('Expected a maintenance limit of 1..50000');
    }
    return this.scalar('aq_maintain_consumer_events', 'SELECT aq.maintain_consumer_events($1)', [limit]);
  }

  /** Publish one independent S1 event. Null means immediate. Both modes share the S1 UUID ledger. */
  async putOne(lane: LaneId, id: string, body: Buffer, at: Date | null = null, ttlMs?: number): Promise<boolean> {
    if (!Buffer.isBuffer(body)) throw new TypeError('Expected a Buffer payload');
    const encoded = this.#encoder ? this.#encoder.encode(body) : body;
    if (this.#auto) return this.#auto.push('s1', lane, id, encoded, at, ttl(ttlMs));
    const name = 'aq_s1_put', text = 'SELECT aq.s1_put($1,$2,$3,$4,$5)';
    const values = [laneParam(lane), id, encoded, at === null ? null : timestamp(at), ttl(ttlMs)];
    // Pool checkout may wait. The pipeline snapshots only deferred writes.
    if (this.#pipeline) {
      return (await this.#pipeline.rows<[boolean]>(name, text, values, encoded === body ? 2 : undefined))[0][0];
    }
    if (encoded === body) values[2] = Buffer.from(body);
    return (await this.rows<[boolean]>(name, text, values))[0][0];
  }

  /** Pass null to start. A successful S1 message may be ACKed while rotating shards in the same lane and mode. */
  async turnOne(lane: LaneId, shard: number, scheduled: boolean, previous: Ticket | null,
                timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<OneTurn> {
    if (shardKey(shard) === null || typeof scheduled !== 'boolean' ||
        (previous !== null && (!previous?.eventId || !previous.receipt))) {
      throw new TypeError('Expected shard, scheduled flag, and a complete ticket or null');
    }
    const rows = await this.rows<OneRow>('aq_s1_turn', 'SELECT * FROM aq.s1_turn($1,$2,$3,$4,$5,$6,$7)',
      [laneParam(lane), shard, scheduled, previous?.eventId ?? null, previous?.receipt ?? null,
        timeoutMs === DEFAULT_ACK_TIMEOUT_MS ? DEFAULT_ACK_INTERVAL : duration(timeoutMs),
        previous ? this.#hints.get(previous) ?? null : null]);
    const row = rows[0];
    const acknowledged = row[0];
    if (row[1] === null) return { acknowledged, message: null };
    const next = { eventId: row[1], receipt: row[2], payload: this.#decoder ? this.#decoder.decode(row[3]) : row[3], scheduledAt: row[4], expiresAt: row[5], ackDueAt: row[6] };
    const hint = row[7];
    if (hint !== null) this.#hints.set(next, hint);
    return { acknowledged, message: next };
  }

  async ackOne(id: string, receipt: string): Promise<boolean> {
    return this.scalar('aq_s1_ack', 'SELECT aq.s1_ack($1,$2)', [id, receipt]);
  }

  async failOne(id: string, receipt: string, error: string): Promise<boolean> {
    return this.scalar('aq_s1_fail', 'SELECT aq.s1_fail($1,$2,$3)', [id, receipt, error]);
  }

  async enqueue(lane: LaneId, eventId: string, payload: string, ttlMs?: number): Promise<boolean> {
    if (typeof payload !== 'string') throw new TypeError('Expected a string payload');
    if (this.#encoder) payload = this.#encoder.encodeText(payload);
    if (this.#auto) return this.#auto.push('text', lane, eventId, payload, null, ttl(ttlMs));
    if (this.#fastSingle) return this.scalar('aq_solo_put', 'SELECT aq.solo_put($1,$2,$3,$4)',
      [laneParam(lane), eventId, payload, ttl(ttlMs)]);
    return this.scalar('aq_enqueue_once', 'SELECT aq.enqueue_once($1,$2,$3,$4)',
      [laneParam(lane), eventId, payload, ttl(ttlMs)]);
  }

  async consume(lane: LaneId, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Message | null> {
    if (this.#fastSingle) return (await this.turn(lane, null, timeoutMs)).message;
    const rows = await this.rows<MessageRow>('aq_consume_once', 'SELECT * FROM aq.consume_once($1,$2,1)',
      [laneParam(lane), duration(timeoutMs)]);
    return rows.length ? message(rows[0], this.#decoder) : null;
  }

  async ack(eventId: string, receipt: string): Promise<boolean> {
    return this.scalar('aq_ack_once', 'SELECT aq.ack_once($1,$2)', [eventId, receipt]);
  }

  async fail(eventId: string, receipt: string, error: string): Promise<boolean> {
    return this.scalar('aq_fail_once', 'SELECT aq.fail_once($1,$2,$3)', [eventId, receipt, error]);
  }

  /** Pass null to start. Only a newly applied ACK may take the next item. */
  async turn(lane: LaneId, previous: Ticket | null, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Turn> {
    if (previous !== null && (!previous?.eventId || !previous.receipt)) {
      throw new TypeError('Expected either a complete ticket or null to start');
    }
    const [row] = await this.rows<[boolean, ...MessageRow]>(
      this.#fastSingle ? 'aq_solo_turn' : 'aq_turn_once',
      this.#fastSingle ? 'SELECT * FROM aq.solo_turn($1,$2,$3,$4)' :
        'SELECT * FROM aq.ack_and_consume_once($1,$2,$3,$4)',
      [laneParam(lane), previous?.eventId ?? null, previous?.receipt ?? null, duration(timeoutMs)]);
    const [acknowledged, eventId, receipt, payload, expiresAt, ackDueAt] = row;
    return {
      acknowledged,
      message: eventId === null ? null : message([eventId, receipt, payload, expiresAt, ackDueAt], this.#decoder),
    };
  }

  /** ACK the previous immediate item and receive one from the named shard. */
  async turnShard(lane: LaneId, shard: number, previous: Ticket | null, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Turn> {
    if (shardKey(shard) === null || (previous !== null && (!previous?.eventId || !previous.receipt))) {
      throw new TypeError('Expected shard and a complete ticket or null');
    }
    const [[acknowledged,eventId,receipt,payload,expiresAt,ackDueAt,hint]] =
      await this.rows<[boolean,...MessageRow,string]>('aq_scale_turn',
        'SELECT * FROM aq.scale_turn($1,$2,$3,$4,$5,$6)',
        [laneParam(lane),shard,previous?.eventId ?? null,previous?.receipt ?? null,duration(timeoutMs),
          previous ? this.#hints.get(previous) ?? null : null]);
    if (eventId === null) return { acknowledged, message:null };
    const next = message([eventId, receipt, payload, expiresAt, ackDueAt], this.#decoder);
    this.#hints.set(next,hint);
    return { acknowledged, message:next };
  }

  /** Whole-range completion plus the next claim. Keep lane and mode stable.
   * A previous ticket can be ACKed while switching to another shard. */
  async turnBlockShard(lane: LaneId, shard: number, previous: Block | null, options: ShardOptions = {})
    : Promise<{acknowledged:boolean,group:ShardBlock|null}> {
    const {scheduled=false,buffered=true,limit=1,timeoutMs=DEFAULT_ACK_TIMEOUT_MS} = options;
    if (shardKey(shard) === null || typeof scheduled !== 'boolean' || typeof buffered !== 'boolean' ||
        !Number.isInteger(limit) || limit<1 || limit>1000 || (previous !== null &&
          (!previous?.blockId || !previous.receipt || !Number.isInteger(previous.first) || previous.first<0))) {
      throw new TypeError('Expected shard, valid mode, limit and a previous range or null');
    }
    const [r] = await this.rows<[boolean,...ScheduledRow]>('aq_scale_block_turn',
      'SELECT * FROM aq.scale_block_turn($1,$2,$3,$4,$5,$6,$7,$8,$9)',
      [laneParam(lane),shard,previous?.blockId ?? null,previous?.first ?? null,previous?.receipt ?? null,
        limit,duration(timeoutMs),buffered,scheduled]);
    return {acknowledged:r[0],group:r[1] === null ? null :
      this.decoded(decodeScheduledBlock(buffered,r[1],r[2],r[3],r[4],r[5],r[6],r[7],r[8],r[9]))};
  }

  /** Publish a UUID batch with the same ledger as the immediate buffered channel. */
  async enqueueBuffered(lane: LaneId, ids:readonly string[], bodies:readonly Buffer[], ttlMs?:number):Promise<number> {
    if (ids.length!==bodies.length || !ids.length || ids.length>1000) throw new RangeError('Expected 1..1000 pairs');
    const positions=await this.scalar<number[]>('aq_enqueue_buffered',
      'SELECT aq.enqueue_buffered($1,$2::uuid[],$3::bytea[],$4)',
      [laneParam(lane),uuidArray(ids),this.bodies(bodies),ttl(ttlMs)]);
    return positions.length;
  }

  async enqueueBatch(lane: LaneId, eventIds: readonly string[], payloads: readonly string[],
                     ttlMs?: number): Promise<number> {
    pairs(eventIds.length, payloads.length);
    return this.scalar('aq_enqueue_once_batch', 'SELECT aq.enqueue_once_batch($1,$2::uuid[],$3::text[],$4)',
      [laneParam(lane), uuidArray(eventIds), textArray(this.#encoder ? payloads.map(p => this.#encoder!.encodeText(p)) : payloads), ttl(ttlMs)]);
  }

  async consumeBatch(lane: LaneId, limit: number, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Message[]> {
    const rows = await this.rows<MessageRow>('aq_consume_once_batch',
      'SELECT * FROM aq.consume_once($1,$2,$3)', [laneParam(lane), duration(timeoutMs), limit]);
    return rows.map(row => message(row, this.#decoder));
  }

  async ackBatch(eventIds: readonly string[], receipts: readonly string[]): Promise<number> {
    pairs(eventIds.length, receipts.length);
    return this.scalar('aq_ack_once_batch', 'SELECT aq.ack_once_batch($1::uuid[],$2::uuid[])',
      [uuidArray(eventIds), uuidArray(receipts)]);
  }

  /** A retry must use the same immutable block ID, bodies, order and lane. */
  async enqueueBlock(lane: LaneId, blockId: string, bodies: readonly Buffer[], ttlMs?: number): Promise<boolean> {
    return this.scalar('aq_enqueue_block', 'SELECT aq.enqueue_block($1,$2,$3::bytea[],$4)',
      [laneParam(lane), blockId, this.bodies(bodies), ttl(ttlMs)]);
  }

  async consumeBlock(lane: LaneId, limit = 1000, timeoutMs = DEFAULT_ACK_TIMEOUT_MS): Promise<Block | null> {
    const rows = await this.rows<BlockRow>('aq_consume_block',
      'SELECT block_id, first_offset, receipt, item_count, data, expires_at, ack_due_at FROM aq.consume_block($1,$2,$3)',
      [laneParam(lane), limit, duration(timeoutMs)]);
    return rows.length ? this.decoded(decodeBlock(...rows[0])) : null;
  }

  /** TTL starts at the absolute scheduled instant. Snapshot inputs before any pool wait. */
  async sendAt(lane: LaneId, id: string, body: Buffer, at: Date, ttlMs?: number): Promise<boolean> {
    if (!Buffer.isBuffer(body)) throw new TypeError('Expected a Buffer payload');
    const encoded = this.#encoder ? this.#encoder.encode(body) : body;
    if (this.#auto) return this.#auto.push('scheduled', lane, id, encoded, at, ttl(ttlMs));
    const snapshot = encoded === body ? Buffer.from(body) : encoded;
    if (this.#fastSingle) return this.scalar('aq_solo_send_at', 'SELECT aq.solo_send_at($1,$2,$3,$4,$5)',
      [laneParam(lane), id, snapshot, timestamp(at), ttl(ttlMs)]);
    return this.scalar('aq_send_at', 'SELECT aq.send_at($1,$2,$3::bytea,$4::timestamptz,$5)',
      [laneParam(lane), id, snapshot, timestamp(at), ttl(ttlMs)]);
  }

  /** One commit. Count only new UUIDs. Shared time avoids sending a timestamp per item. */
  async sendAtBatch(lane: LaneId, ids: readonly string[], bodies: readonly Buffer[],
                    at: Date | readonly Date[], ttlMs?: number): Promise<number> {
    if (ids.length !== bodies.length || ids.length < 1 || ids.length > 1000) {
      throw new RangeError('Expected 1..1000 scheduled pairs');
    }
    const shared = at instanceof Date;
    if (!shared && (!Array.isArray(at) || at.length !== ids.length)) {
      throw new RangeError('Expected a shared Date or one Date per body');
    }
    return this.scalar(shared ? 'aq_send_at_batch' : 'aq_send_at_times', shared
      ? 'SELECT cardinality(aq.send_at_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz,$5))'
      : 'SELECT cardinality(aq.send_at_batch($1,$2::uuid[],$3::bytea[],$4::timestamptz[],$5))',
      [laneParam(lane), uuidArray(ids), this.bodies(bodies), shared ? timestamp(at) : timestampArray(at), ttl(ttlMs)]);
  }

  /** Immutable block membership, order and time must be stable across retries. */
  async sendAtBlock(lane: LaneId, blockId: string, bodies: readonly Buffer[],
                    at: Date, ttlMs?: number): Promise<boolean> {
    return this.scalar('aq_send_at_block', 'SELECT aq.send_at_block($1,$2,$3::bytea[],$4::timestamptz,$5)',
      [laneParam(lane), blockId, this.bodies(bodies), timestamp(at), ttl(ttlMs)]);
  }

  private scheduledRows(lane: LaneId, limit: number, timeout: string, buffered: boolean,
                        shard?: number): Promise<ScheduledRow[]> {
    if (typeof buffered !== 'boolean') throw new TypeError('Expected a boolean buffered flag');
    return this.rows<ScheduledRow>('aq_consume_scheduled', 'SELECT * FROM aq.consume_scheduled($1,$2,$3,$4,$5)',
      [laneParam(lane), limit, timeout, buffered, shardKey(shard)]);
  }

  async consumeScheduled(lane: LaneId, limit = this.#fastSingle ? 1 : 1000, timeoutMs = DEFAULT_ACK_TIMEOUT_MS, buffered = true,
                         shard?: number): Promise<ScheduledBlock | null> {
    if (this.#fastSingle && limit === 1 && buffered === true && shard === undefined) {
      return (await this.turnScheduled(lane, null, 1, timeoutMs)).group;
    }
    const [row] = await this.scheduledRows(lane, limit, duration(timeoutMs), buffered, shard);
    return row ? this.decoded(decodeScheduledBlock(buffered, ...row)) : null;
  }

  /** Commit a successful range and claim the next in one round trip. Pass null to start.
   * An invalid or already completed receipt cannot claim another range. */
  async turnScheduled(lane: LaneId, previous: ScheduledBlock | null, limit = this.#fastSingle ? 1 : 1000,
                      timeoutMs = DEFAULT_ACK_TIMEOUT_MS, buffered = true, shard?: number): Promise<ScheduledTurn> {
    if (previous !== null && (!previous?.blockId || !previous.receipt ||
        !Number.isInteger(previous.first) || previous.first < 0)) {
      throw new TypeError('Expected a scheduled range or null to start');
    }
    if (typeof buffered !== 'boolean') throw new TypeError('Expected a boolean buffered flag');
    const single = this.#fastSingle && limit === 1 && buffered && shard === undefined
      && (previous === null || previous.count === 1);
    const ticket = [laneParam(lane), previous?.blockId ?? null, previous?.first ?? null, previous?.receipt ?? null];
    const [row] = single
      ? await this.rows<[boolean, ...ScheduledRow]>('aq_solo_scheduled',
          'SELECT * FROM aq.solo_scheduled($1,$2,$3,$4,$5)', [...ticket, duration(timeoutMs)])
      : await this.rows<[boolean, ...ScheduledRow]>('aq_turn_scheduled',
          'SELECT * FROM aq.ack_and_consume_scheduled($1,$2,$3,$4,$5,$6,$7,$8)',
          [...ticket, limit, duration(timeoutMs), buffered, shardKey(shard)]);
    return {
      acknowledged: row[0],
      group: row[1] === null ? null : this.decoded(single
        ? decodeSolo(row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8], row[9])
        : decodeScheduledBlock(buffered, row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8], row[9])),
    };
  }

  /** A database-clock hint after an empty receive. This query never claims an item. */
  async scheduleWaitMs(lane: LaneId, buffered = true, shard?: number, maxPollMs = 200): Promise<number> {
    return this.waitHint(lane, buffered, shard, maxPollMs, this.#fastSingle);
  }

  private async waitHint(lane: LaneId, buffered: boolean, shard: number | undefined,
                          maxPollMs: number, solo: boolean): Promise<number> {
    checkPoll(maxPollMs);
    if (typeof buffered !== 'boolean') throw new TypeError('Expected a boolean buffered flag');
    const delay = solo && buffered && shard === undefined
      ? await this.scalar<number>('aq_solo_wait', 'SELECT aq.solo_wait_ms($1,$2)', [laneParam(lane), maxPollMs])
      : await this.scalar<number>('aq_schedule_wait', 'SELECT aq.schedule_wait_ms($1,$2,$3,$4)',
          [laneParam(lane), buffered, shardKey(shard), maxPollMs]);
    if (!Number.isInteger(delay) || delay < 0 || delay > maxPollMs) {
      throw new Error('Invalid schedule wait from database');
    }
    return delay;
  }

  /** Retry empty receives only. Abort stops sleeping but never discards a committed range. */
  async waitScheduled(lane: LaneId, options: ScheduledWaitOptions = {}): Promise<ScheduledBlock | null> {
    const {limit = this.#fastSingle ? 1 : 1000, timeoutMs = DEFAULT_ACK_TIMEOUT_MS, buffered = true, shard, maxPollMs = 200, signal} = options;
    checkPoll(maxPollMs);
    while (!signal?.aborted && !this.#closing) {
      const range = await this.consumeScheduled(lane, limit, timeoutMs, buffered, shard);
      if (range || signal?.aborted || this.#closing) return range;
      const delay = this.#fastSingle && limit !== 1
        ? await this.waitHint(lane, buffered, shard, maxPollMs, false)
        : await this.scheduleWaitMs(lane, buffered, shard, maxPollMs);
      // Avoid spinning while another worker briefly holds the eligible row.
      try {
        await sleep(Math.max(1, delay), undefined, {signal});
      } catch (error) {
        if (signal?.aborted && error instanceof Error && error.name === 'AbortError') return null;
        throw error;
      }
    }
    return null;
  }

  /** Acknowledge the received range once every item in it has succeeded. */
  async ackBlock(block: Block): Promise<boolean> {
    return this.scalar('aq_ack_block', 'SELECT aq.ack_block($1,$2,$3)',
      [block.blockId, block.first, block.receipt]);
  }

  async ackItem(block: Block, index: number): Promise<boolean> {
    checkIndex(index, block.count);
    return this.scalar('aq_ack_item', 'SELECT aq.ack_item($1,$2,$3,$4)',
      [block.blockId, block.first, block.receipt, block.first + index]);
  }

  async failItem(block: Block, index: number, error: string): Promise<boolean> {
    checkIndex(index, block.count);
    return this.scalar('aq_fail_item', 'SELECT aq.fail_item($1,$2,$3,$4,$5)',
      [block.blockId, block.first, block.receipt, block.first + index, error]);
  }
}
