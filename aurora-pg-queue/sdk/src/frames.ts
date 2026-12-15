import { hash } from 'node:crypto';
import { bodyRange, byteaArray, eventTimestamps, textArray, timestamp, unpackBodies } from './arrays.js';
import type { Batch } from './auto-batch.js';
import { PayloadCodec, type CompressionOptions } from './codec.js';

const FRAME_LIMIT = 16 * 1024 * 1024;
type Submit = (name: string, text: string, args: unknown[]) => Promise<boolean[]>;

// Hash each original body so retries can use different frame boundaries.
function signatures(bodies: Buffer[]): Buffer {
  return byteaArray(bodies.map(body => hash('sha256', body, 'buffer')));
}

export class EventFrames {
  private readonly frame: PayloadCodec;

  constructor(private readonly codec: PayloadCodec, options: CompressionOptions) {
    this.frame = new PayloadCodec({ ...options, maxBytes: FRAME_LIMIT });
  }

  async publish(b: Batch, ids: Buffer, pack: boolean, submit: Submit): Promise<boolean[]> {
    const raw = unpackBodies(b.bodies);
    const types = b.types!;
    const at = b.dates?.[0] ?? null;
    let digests: Buffer | undefined;
    if (pack && raw.length >= 2 && types.every(type => type === types[0]) &&
        (!b.dates || b.dates.every(date => date?.getTime() === at?.getTime()))) {
      const wires: Buffer[] = [];
      for (let i = 0; i < raw.length;) {
        const end = raw.length - i === 65 ? i + 63 : Math.min(i + 64, raw.length);
        const group = raw.length <= 64 ? b.bodies : bodyRange(raw, i, end, FRAME_LIMIT);
        if (!group || group.length > FRAME_LIMIT) break;
        const wire = this.frame.encode(group);
        if (wire === group || wire.length + 36 * (end - i) >= group.length) break;
        wires.push(wire);
        i = end;
      }
      if (wires.length === Math.ceil(raw.length / 64)) {
        digests = signatures(raw);
        const single = wires.length === 1;
        try {
          return await submit(single ? 'aq_publish_frame' : 'aq_publish_frames',
            single ? 'SELECT aq.publish_frame($1,$2::uuid[],$3,$4::bytea[],$5::bytea,$6::timestamptz,$7)'
              : 'SELECT aq.publish_frames($1,$2::uuid[],$3,$4::bytea[],$5::bytea[],$6::timestamptz,$7)',
            [b.lane, ids, types[0], digests, single ? wires[0] : byteaArray(wires), at ? timestamp(at) : null, b.ttl]);
        } catch (error) {
          // Only AQ001 confirms rollback and requests per-ID checks.
          if ((error as {code?: string})?.code !== 'AQ001') throw error;
        }
      }
    }
    let changed = false;
    const encoded = raw.map(body => {
      const out = this.codec.encode(body);
      if (out !== body) changed = true;
      return out;
    });
    const args = [b.lane, ids, textArray(types), changed ? byteaArray(encoded) : b.bodies,
      b.dates ? eventTimestamps(b.dates) : null, b.ttl];
    if (!changed) return submit('aq_publish_events_mask',
      'SELECT aq.publish_events_mask($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6)', args);
    return submit('aq_publish_encoded_events',
      'SELECT aq.publish_encoded_events($1,$2::uuid[],$3::text[],$4::bytea[],$5::timestamptz[],$6,$7::bytea[])',
      [...args, digests ?? signatures(raw)]);
  }

  private read(data: unknown): Buffer[] {
    const bodies = unpackBodies(this.frame.decodeFrame(data as Buffer), true);
    for (const body of bodies) this.codec.checkSize(body);
    return bodies;
  }

  // Partial claims copy selected bodies to avoid retaining undelivered siblings.
  decode(rows: unknown[][], offset: number): void {
    if (!rows.length) return;
    const first = rows[0][offset];
    if (first != null && rows[0][offset + 2] != null &&
        rows.every((r, i) => r[offset] === first && r[offset + 1] === i && (!i || r[offset + 2] == null))) {
      const bodies = this.read(rows[0][offset + 2]);
      if (rows.length > bodies.length) throw new Error('Missing frame member');
      for (let i = 0; i < rows.length; i++) {
        rows[i][2] = rows.length === bodies.length ? bodies[i] : Buffer.from(bodies[i]);
      }
      return;
    }
    const frames = new Map<unknown, { wire?: unknown; members: unknown[][] }>();
    for (const row of rows) {
      const id = row[offset];
      if (id == null) {
        row[2] = this.codec.decode(row[2] as Buffer);
        continue;
      }
      let frame = frames.get(id);
      if (!frame) {
        frame = { members: [] };
        frames.set(id, frame);
      }
      frame.members.push(row);
      if (row[offset + 2] != null) {
        if (frame.wire != null) throw new Error('Duplicate shared frame');
        frame.wire = row[offset + 2];
      }
    }
    for (const {wire, members} of frames.values()) {
      const bodies = this.read(wire);
      const seen = new Uint8Array(bodies.length);
      for (const row of members) {
        const index = row[offset + 1];
        if (typeof index !== 'number' || !Number.isInteger(index) || !bodies[index]) {
          throw new Error('Missing frame member');
        }
        if (seen[index]) throw new Error('Duplicate frame member');
        seen[index] = 1;
        row[2] = members.length === bodies.length ? bodies[index] : Buffer.from(bodies[index]);
      }
    }
  }
}
