# 일반·예약 큐를 여러 워커로 처리하기

SDK 0.4.0에서 워커는 처리 경로(`lane`) 하나를 16개 구역(`shard`, 0~15)으로 나눠 조회할 수 있다. **발행할 때 사용한 고유 번호의 기록 방식을 먼저 확인한다.** 기존 메시지를 다시 발행하지 않아도 같은 저장소를 읽는 워커로 교체할 수 있다.

## 설치와 한도 설정

새 전용 DB는 [install.sql](../install.sql)을 적용한다. 기존 DB는 [BIGINT 전환 절차](../bigint.md)를 확인한다.

아래는 새 경로에 고객·공급사·채널 한도를 설정하는 예다. 기존 경로에 이미 세 한도가 있으면 마지막 줄만 실행한다.

```sql
SELECT aq.set_quota('tenant:42', 60, 6000);
SELECT aq.set_quota('provider:mail', 1, 100000);
SELECT aq.set_quota('channel:email', 1, 10000);
INSERT INTO aq.lane(lane_id, quota_keys)
VALUES (42, ARRAY['tenant:42', 'provider:mail', 'channel:email']);
SELECT aq.configure_scale(42, 32);
```

`32`는 구역이 공유 한도에서 미리 확보할 수량의 기준이다. 단건 인수도 한도를 여러 건씩 확보해 두면 매번 같은 한도 행의 잠금을 기다리는 일이 줄어든다. 확보 즉시 모든 차원에서 차감하며, 한도마다 정해진 시간 구간이 겹치는 동안만 쓸 수 있다. 공용 한도가 소진되면 같은 경로의 다른 구역에서 남은 수량도 가져올 수 있다.

- 설정 범위는 1~65,536이다. 작은 값은 다른 경로가 쓸 여유를 더 남긴다. 큰 값은 공유 잠금을 줄이지만, 쓰지 못한 수량이 만료되면 실제 처리량이 한도에 못 미칠 수 있다. 한 번에 요청한 메시지 수가 설정값보다 크면 요청량까지 받을 수 있다.
- 설정을 생략해도 공유 한도를 매번 확인한다. 기존 워커와 한도는 공유하지만 이전 `configure_reserve` 설정과 구역별 잔액은 별개다. 여러 방식이 동시에 미리 확보하면 서로 쓸 수 있는 수량이 줄어든다.

## 발행과 인수 API 짝맞추기

UUID는 발행 전에 정해 두는 고유 번호다. 아래에서 `S`는 `scheduled`(예약 여부), `B`는 `buffered`(개별 UUID 보존 여부)다. `turnBlockShard`의 기본값은 `S=false`, `B=true`다.

| 발행 API | 기존 인수 API | 구역별 인수 API | 중복 검사 기준 |
|---|---|---|---|
| `enqueue`, `enqueueBatch` | `consume`, `turn`, `consumeBatch` | `turnShard` | `aq.once_job`의 개별 UUID |
| `enqueueBuffered`, `buffered(...).enqueue` | `buffered(...).process` | `turnBlockShard` 기본값 | `aq.buffered_event`의 개별 UUID |
| `sendAt`, `sendAtBatch`, `bufferedAt(...).enqueue` | `consumeScheduled`, `turnScheduled`, `bufferedAt(...).process` | `turnBlockShard`, S=true, B=true | `aq.buffered_event`의 개별 UUID |
| `enqueueBlock` | `consumeBlock` | `turnBlockShard`, S=false, B=false | `aq.once_block`의 블록 UUID |
| `sendAtBlock` | `consumeScheduled`, `turnScheduled`에서 B=false | `turnBlockShard`, S=true, B=false | `aq.once_block`의 블록 UUID |

- **재발행은 같은 저장소·경로·번호·본문·예약 시각으로 한다.** 다른 저장소에 같은 UUID를 쓰면 별개 업무로 등록될 수 있다. 일반 버퍼와 예약 발행은 개별 UUID 기록을 공유하므로 같은 ID를 일반에서 예약으로 바꿔 쓸 수 없다. 동일한 발행을 반복해도 최초 만료 기한은 늘어나지 않는다.
- 일반 문자열은 한 건씩 관리하기 쉽다. `enqueueBuffered(lane, ids, bodies, ttlMs)`는 1~1,000개의 UUID와 `Buffer` 본문을 즉시 한 번에 보내며 신규 건수를 반환한다. 개별 UUID를 유지하면 재시도 때 묶음을 바꿀 수 있지만 메시지마다 기록을 남긴다. 고정 블록은 쓰기 비용이 작지만 ID·순서·본문을 모두 유지해야 한다. 메시지 식별자는 블록 UUID와 원래 위치의 조합이다.
- 일반 큐의 TTL(최초 인수 허용 기한)은 발행 시각부터, 예약 큐는 지정한 시각부터 센다. 기한이 지나면 새 인수가 차단된다. 원문을 실제로 지우려면 [시간별 파티션 관리](../retention.md)가 필요하다.

## 일반 큐 단건 워커

첫 호출에는 `null`을 보낸다. 다음 호출에 성공한 메시지를 그대로 넘기면 이전 ACK(완료 확인)와 다음 한 건의 인수를 같은 트랜잭션에서 처리한다. DB 왕복이 한 번 줄어든다. SDK는 원본 객체에 연결해 둔 행 위치로 ACK 대상을 먼저 찾고 ID와 인수 확인 번호를 검증한다. 위치가 달라지면 ID로 다시 찾는다.

```ts
import { setTimeout as sleep } from 'node:timers/promises';
import { Queue, workerShards, type Message, type Turn } from 'pgque-aurora';

export async function serveImmediate(
  signal: AbortSignal, workerId: number, workers: number,
  handle: (id: string, text: string) => Promise<'ok' | 'rejected'>,
) {
  const shards = workerShards(workerId, workers);
  const q = new Queue({ max: 2 });
  let previous: Message | null = null;
  try {
    while (!signal.aborted) {
      let idle = true;
      for (const shard of shards) {
        if (signal.aborted) break;
        const next: Turn = await q.turnShard(42, shard, previous);
        if (previous && !next.acknowledged) throw new Error('이전 ACK 거절');
        previous = null;
        const job = next.message;
        if (!job) continue;
        idle = false;
        if (await handle(job.eventId, job.payload) === 'ok') {
          previous = job;
        } else if (!await q.fail(job.eventId, job.receipt, '처리 거절')) {
          throw new Error('실패 기록 거절');
        }
      }
      if (idle && !signal.aborted) await sleep(25);
    }
    if (previous && !await q.ack(previous.eventId, previous.receipt)) {
      throw new Error('마지막 ACK 거절');
    }
  } finally {
    await q.close();
  }
}
```

## 예약 큐 단건 워커

`sendAt(lane, id, body, at, ttlMs)`로 발행한 작업을 한 건씩 읽는다. DB는 예약 시각이 된 원본 블록에서 인수 가능한 구간만 읽는다. 일반 큐로 옮기는 작업은 없다. 예약이 아직 이르거나 한도에 도달하면 `group`이 `null`일 수 있다.

```ts
import { setTimeout as sleep } from 'node:timers/promises';
import { Queue, workerShards, type ShardBlock } from 'pgque-aurora';

export async function serveScheduled(
  signal: AbortSignal, workerId: number, workers: number,
  handle: (id: string, body: Buffer) => Promise<'ok' | 'rejected'>,
) {
  const shards = workerShards(workerId, workers);
  const q = new Queue({ max: 2 });
  const options = { scheduled: true, buffered: true, limit: 1 };
  let previous: ShardBlock | null = null;
  try {
    while (!signal.aborted) {
      let idle = true;
      for (const shard of shards) {
        if (signal.aborted) break;
        const next = await q.turnBlockShard(42, shard, previous, options);
        if (previous && !next.acknowledged) throw new Error('이전 구간 ACK 거절');
        previous = null;
        const group: ShardBlock | null = next.group;
        if (!group) continue;
        idle = false;
        const id = group.eventId(0);
        if (id === null) throw new Error('개별 UUID 누락');
        if (await handle(id, group.body(0)) === 'ok') {
          previous = group;
        } else if (!await q.failItem(group, 0, '처리 거절')) {
          throw new Error('실패 기록 거절');
        }
      }
      if (idle && !signal.aborted) await sleep(25);
    }
    if (previous && !await q.ackBlock(previous)) throw new Error('마지막 구간 ACK 거절');
  } finally {
    await q.close();
  }
}
```

두 예제에서 `handle`은 성공하면 `'ok'`, 실패가 확실할 때만 `'rejected'`를 반환한다. 결과를 모르면 예외를 던진다. 종료 신호를 받으면 진행 중인 인수와 처리를 마치고 마지막 성공 건을 별도로 확인한다. 호출자는 `AbortController.abort()`로 종료를 요청한 뒤 함수가 끝날 때까지 기다린다.

## 배치와 오류 처리

- `turnBlockShard`의 `limit`은 1~1,000이다. 한 번에 한 블록의 연속 구간만 받는다. 실제 `group.count`만큼 **모두 처리한 후에만** 다음 호출에 넘긴다. 위 단건 예제의 숫자만 바꾸면 미처리 항목도 성공으로 기록된다. 각 본문은 `group.body(i)`, 개별 UUID는 `group.eventId(i)`로 읽는다. 고정 블록에서는 UUID가 `null`이므로 `group.blockId`와 `group.first + i`를 함께 쓴다.
- 부분 성공을 기록하려면 받은 구간 안에서 0부터 세어 `ackItem(group, i)` 또는 `failItem(group, i, reason)`을 호출하고 반환값을 검사한다. 이 경우 다음 호출은 `previous=null`로 시작한다. `timeoutMs`는 구간 전체가 공유하는 ACK 기한으로 기본 15분이다.
- 이전 성공 건을 넘길 때 구역은 바꿀 수 있다. 경로와 두 모드는 유지한다. 이미 처리한 확인 번호를 다시 넘겨도 추가 인수는 없다. 이때 단건은 기존 성공에 `acknowledged=true`, 구간은 이미 닫혔으므로 `false`를 반환한다.
- DB 오류로 트랜잭션이 취소되면 이전 ACK도 취소된다. 연결 단절로 결과가 불확실하면 **성공이 확실한 직전 업무의 ACK만** 원래 확인 번호로 재시도한다. 업무 자체를 재실행하지 않는다. 인수 커밋 후 응답 유실이나 워커 중단으로 실행은 0회일 수 있다. 미확인 건은 기한 후 실패 보관함(`aq.once_dlq`, `aq.block_dlq`)에 보이며 자동 재전달되지 않는다.

## 병렬 처리 한계

- 고유 번호를 해시해 구역을 정하고, 구역별 대기 인덱스에서 다른 워커가 잠근 행을 건너뛴다. 인덱스 유지에 쓰기 비용이 추가된다. 일반 큐는 만료가 가까운 순서, 예약 큐는 예약 시각 순서로 후보를 찾는다. 구역 전체에 걸친 선입선출은 보장하지 않는다. 한 블록은 구역 하나에 속한다.
- 위 예제에서는 각 큐 종류별로 `workers`를 1~16 사이 같은 값으로 맞추고 `workerId`를 0부터 빠짐없이 배정한다. 고정 배정은 충돌을 줄이지만 한 워커가 중단되면 해당 구역이 멈춘다. [동시 실행 수 자동 조절](workers.md)은 한 프로세스에서 모든 구역을 순회한다. 콜백마다 별도 ACK가 필요하다.
- [발행 파이프라인](pipeline.md)은 독립된 발행 요청의 응답 대기를 겹친다. 앞 요청이 지연되면 같은 연결의 뒤 요청도 늦어진다. `fastSingle`은 기존 단건 경로를 선택하는 옵션이며 두 구역별 메서드는 이 옵션과 무관하게 전용 SQL을 쓴다.
- ACU는 Aurora의 용량 단위다. DB 용량을 늘려도 한도, 잠금, 워커 수, 외부 처리 시간 중 먼저 포화된 요소에서 처리량이 제한된다.
