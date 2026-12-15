# TypeScript로 예약 발송하기

SDK 0.2.0 이상과 예약 함수가 설치된 `aq` 스키마가 필요하다. 아래 예시는 관리자가 42번 처리 경로와 한도를 만들어 둔 경우다. 예약 등록은 DB가 커밋한 뒤에 완료된다. 실제 발송은 예약 워커가 맡는다.

SDK 0.3.0에서 `fastSingle: true`를 켜면 예약 인수량의 기본값이 1이다. 한 건씩 처리하려면 아래 워커 예제에서 `limit: 1`, `queue.turnScheduled(lane, group, 1)`을 사용한다. [단건 설정](README.md)에 SQL 설치와 권한을 설명했다.

## 등록 방법

| 호출 | 장점 | 주의점 |
|---|---|---|
| `sendAt(lane, id, body, at, ttlMs?)` | 한 건씩 등록 결과를 바로 확인한다. | 메시지마다 DB 왕복과 커밋이 발생한다. |
| `sendAtBatch(lane, ids, bodies, at, ttlMs?)` | UUID별 중복 방지를 유지하면서 1~1,000건을 한 번에 등록한다. | 각 UUID를 저장한다. ID·본문·예약 시각을 같은 순서로 전달한다. |
| `bufferedAt(lane, at, options)` | 같은 시각의 여러 발행 요청을 SDK가 묶어 보내고 각 호출에 결과를 돌려준다. | 묶기 위해 잠시 기다린다. 한 건씩 응답을 기다리면 묶음 효과가 없다. |
| `sendAtBlock(lane, blockId, bodies, at, ttlMs?)` | 같은 예약 시각의 1~1,000건을 하나의 고정 블록으로 등록해 ID와 DB 쓰기를 줄인다. | 재시도마다 같은 블록 ID, 본문, 순서와 시각이 필요하다. 다른 블록으로 보내면 중복을 막지 못한다. |

`at`은 시간대가 명확한 `Date`다. `sendAtBatch`에는 공통 `Date` 또는 메시지별 `Date[]`를 쓸 수 있다. SDK는 최초 호출 시점의 본문과 예약 시각을 바이너리로 전송한다. `ttlMs`는 예약 시각부터 최초 인수까지 허용하는 밀리초다. 생략하면 만료되지 않는다. 재시도할 때는 원래의 경로, ID, 본문과 예약 시각을 사용한다.

```ts
import { Queue } from 'pgque-aurora';

const queue = new Queue({ max: 8 });
const lane = 42;
const at = new Date('2030-05-01T09:30:00+09:00');
const ids = ['f57a8fbb-4228-435b-9ff2-cb22a00a7a05', '390e1303-2af6-4669-bb0a-f4fe3478b4db'];
const bodies = [Buffer.from('A'), Buffer.from('B')];
const added = await queue.sendAtBatch(lane, ids, bodies, at, 600_000);
```

단건과 고정 블록은 신규 등록에 `true`, 중복에 `false`를 반환한다. 배치는 실제 신규 등록 수를 반환한다. 한 건씩 호출하면서 함께 등록하려면 위 배치 호출을 다음 코드로 바꾼다.

```ts
const channel = queue.bufferedAt(lane, at, { maxItems: 250, maxWaitMs: 2, ttlMs: 600_000 });
try {
  const inserted = await Promise.all(ids.map((id, i) => channel.enqueue(id, bodies[i])));
} finally {
  await channel.close();
}
```

아직 DB에 전송되지 않은 요청은 프로세스가 중단되면 사라질 수 있다. 승인되지 않은 건은 최초 UUID와 같은 내용으로 재시도한다. `channel.process(handler)`는 해당 경로에 도래한 **모든 예약 시각**의 UUID 메시지를 인수할 수 있다. 채널에 지정한 시각은 발행할 때만 적용된다.

## 중복 방지 범위

`sendAt`, `sendAtBatch`, `bufferedAt`은 같은 개별 UUID 기록을 확인한다. 일반 큐의 `buffered` 발행도 이 기록을 사용하므로 같은 ID를 예약에서 즉시 발행으로 바꾸면 거절된다. 일반 큐의 `enqueue`와 `enqueueBatch`는 별개의 기록을 쓴다. 고정 블록은 블록 ID와 위치가 기준이다. 최초 발행 이후에는 API 계열을 바꾸지 않는다. 같은 ID와 예약 시각으로 TTL만 변경해도 처음 정한 만료 시각은 유지된다.

## 예약 워커와 종료

`consumeScheduled(lane, limit, timeoutMs, buffered, shard?)`는 지금 인수 가능한 구간 하나 또는 `null`을 반환한다. `timeoutMs`는 인수한 구간 전체의 완료 확인 기한이며 기본 15분이다. `waitScheduled`는 빈 결과가 나오면 DB의 다음 조회 시각을 확인하고 다시 인수를 시도한다. 일반 큐와 예약 큐의 인수 함수는 분리돼 있다.

```ts
const stop = new AbortController();
process.once('SIGTERM', () => stop.abort());

try {
  while (!stop.signal.aborted) {
    let group = await queue.waitScheduled(lane, {
      limit: 250, maxPollMs: 200, signal: stop.signal,
    });
    while (group) {
      for (let i = 0; i < group.count; i++) {
        const id = group.eventId(i) ?? group.blockId + '/' + (group.first + i);
        await handleMessage(id, group.body(i));
      }
      if (stop.signal.aborted) {
        if (!await queue.ackBlock(group)) throw new Error('완료 확인 거절');
        break;
      }
      const next = await queue.turnScheduled(lane, group, 250);
      if (!next.acknowledged) throw new Error('이전 구간 완료 확인 실패 또는 중복');
      group = next.group;
    }
  }
} finally {
  await queue.close();
}
```

`turnScheduled(lane, previous, limit, timeoutMs, buffered, shard?)`는 이전 구간의 ACK(완료 확인)와 다음 구간 인수를 한 번에 커밋한다. 연속 처리할 때 구간마다 DB 왕복 한 번을 줄인다. 다음 인수에서 SQL 오류가 나면 이전 ACK도 취소된다. 이전 인수와 같은 `lane`과 `buffered`를 사용한다. `shard`는 다음 인수에만 적용한다. 작업 종료 시에는 `ackBlock`만 호출한다.

| 상황 | `acknowledged` | `group` |
|---|---|---|
| 처음 호출할 때 `previous`가 `null` | `false` | 인수한 구간 또는 `null` |
| 이전 구간 완료를 새로 확인 | `true` | 인수한 구간 또는 `null` |
| 확인 번호가 틀렸거나 이미 완료한 구간 | `false` | 항상 `null` |

응답을 잃고 같은 확인 번호로 재시도해도 새 구간을 중복 인수하지 않는다. 첫 요청이 이미 커밋됐다면 그때 인수한 다음 구간은 재전달되지 않고, 기한이 지나면 미확인 목록에 표시된다.

- `handleMessage`는 앱의 실제 처리 함수다. 도중에 예외가 발생하면 해당 구간은 미확인 상태로 남고 완료 기한 뒤 `aq.block_dlq`에 표시된다. 부분 성공을 기록해야 하면 항목별로 `ackItem(group, i)` 또는 `failItem(group, i, reason)`을 사용한다. 인수한 구간은 자동 재전달되지 않는다.
- `buffered`의 기본값 `true`는 UUID 메시지용이다. 고정 블록 워커에는 `buffered: false`를 지정한다. 이때 `group.eventId(i)`는 `null`이며 블록 ID와 원래 위치가 메시지의 고유 번호다. 두 방식을 함께 쓸 때는 각각 워커가 필요하다.
- `shard`는 해시로 분배한 처리 구역 번호다. 생략하면 모든 구역에서 가져온다. 여러 워커에 0~15번을 나눠 맡길 때는 빠지는 구역이 없도록 한다. `group.shard`와 `group.scheduledAt`으로 실제 구역과 예약 시각을 확인할 수 있다.
- `maxPollMs`는 새 예약을 놓치지 않기 위한 빈 조회 후 최대 대기 시간이다. 기본값은 200ms이고 범위는 1~1,000ms다. 줄이면 새 예약 감지가 빨라지는 대신 DB 조회가 늘어난다. 정체, 속도 제한, 네트워크와 업무 수행 시간은 별도다. 직접 조회 주기를 제어할 때는 `scheduleWaitMs(lane, buffered, shard, maxPollMs)`를 사용한다.
- `abort()`는 대기와 다음 조회를 중단한다. 이미 DB에 인수 요청이 들어갔다면 결과를 기다리며, 커밋된 구간은 그대로 반환한다. 받아온 구간을 마무리한 뒤 큐를 닫는다.
