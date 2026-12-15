# Aurora 작업 큐 TypeScript SDK

SDK 0.13.0은 큐 ID를 64비트 정수로 저장하는 SQL 0.13.0과 함께 사용한다. DB 자동 관리에는 [pg_cron 설치 안내](../cron.md)를 따른다. 이 경우 별도 정리용 프로세스를 띄우거나 수동 스키마 설치를 중복 실행하지 않는다.

내장 zstd가 있는 Node.js 22.15 이상인 22 계열 또는 23.8 이상을 사용한다. 이 SDK는 PostgreSQL `aq` 스키마에 연결한다. 기존 PgQue용 클라이언트와 API가 다르다. 새 DB에는 상위 폴더의 [install.sql](../install.sql)을 적용하고, 관리자 권한으로 [경로와 한도](../once.md)를 먼저 설정한다.

앱에서 제공된 tgz 파일을 `npm install ./pgque-aurora-0.13.0.tgz`로 설치한 경우 `import { Queue } from "pgque-aurora"`를 사용한다. 아래 예시는 SDK 소스 폴더에서 직접 빌드하는 경우다. [예약 발송과 워커 사용법](scheduled.md)에 발행·대기·종료 예제가 있다.

SDK 소스에서 의존성을 설치한 뒤 빌드한다.

```sh
npm ci
npm run build
```

`new Queue()`는 `PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER`, `PGPASSWORD` 환경 변수로 PostgreSQL에 연결한다. `connectionString`, `ssl`, `max` 등 pg 연결 풀 설정도 전달할 수 있다. 풀은 여러 DB 연결을 재사용한다. 프로세스마다 인스턴스를 한 번 만들고 종료 시 `close()`를 호출한다. DB에 보내는 각 SQL 문은 독립적으로 자동 커밋된다. 애플리케이션에서 인수 호출이 성공한 뒤에만 수신한 작업을 시작한다.

[시간별 파티션 관리](../retention.md)를 적용하면 만료 시각에 인수가 차단되고, 이후 관리 작업이 본문을 삭제한다.

## 0.13.0 자동 벌크와 zstd 통합 압축

기본 설정은 `autoBatch: true`와 `compression: 'pack'`이다. SDK는 동시에 들어온 `publishEvent`, `putOne`, `enqueue`, `sendAt`을 API 종류·큐 ID·TTL별로 모아서 보낸다. 기본 모드에서 `publishEvent`는 이벤트 종류와 예약 시각으로 한 번 더 구분한다. `putOne`은 일반·예약 메시지가 섞여도 각 메시지의 시각을 유지한다. `sendAt`은 시각이 같으면 시각 하나만 전송한다. 기존 `buffered()`, `bufferedAt()`과 명시적 벌크 API도 계속 사용할 수 있다.

```ts
import { Queue, type EventToPublish, type DeliveredEvent } from 'pgque-aurora';

const client = new Queue({
  pipelineDepth: 8,
  autoBatch: { maxItems: 64, maxWaitMs: 2, maxBytes: 1048576 },
  compression: 'pack',
});

async function publishWindow(events: EventToPublish[]) {
  // 한 번에 처리할 입력 수를 제한하고 각 이벤트의 고유 ID를 재사용한다.
  const results = await Promise.allSettled(events.map(e => client.publishEvent(42n, e, 3600000)));
  return results;
}

async function processWindow(saveToS3: (e: DeliveredEvent) => Promise<void>, scheduled = false) {
  return client.processEvents(42n, 'archive', saveToS3, {
    limit: 64, concurrency: 8, scheduled, worker: 'archive-01',
  });
}
```

- 자동 벌크는 기본으로 켜져 있다. 첫 건부터 2ms, 최대 64건 또는 본문 배열 1MiB 중 먼저 도달한 조건으로 보낸다. `maxItems`에 1~1,000건을 지정할 수 있다. 통합 압축 이벤트의 자동 묶음은 최대 64건이다. `autoBatch: false`는 호출별로 커밋한다. 묶음보다 큰 본문은 한 건으로 보낸다. 타이머에는 Node.js 실행 지연, DB 연결 대기와 커밋 시간이 포함되지 않는다.
- 한 건을 `await`한 뒤 다음 건을 호출하는 반복문에서는 합칠 요청이 없다. 여러 요청이 같은 프로세스와 같은 Queue 인스턴스를 사용해야 한다. 이미 배열이 있는 발행자는 `publishEvents` 등 명시적 벌크 API를 쓰면 타이머와 대기 버퍼를 생략할 수 있다.
- 대기 및 전송 중인 요청은 기본 8,192건, 본문과 주요 필드 합계 64MiB까지 받는다. 이벤트 본문은 압축 전 크기로 계산한다. `maxPending`과 `maxPendingBytes`로 조정한다. 초과 시 추가 요청을 거절한다. Node.js 객체와 DB 전송 버퍼 등 실제 메모리는 이보다 클 수 있다.
- 각 호출은 DB 커밋 응답 후 신규 등록이면 `true`, 기존 요청이면 `false`를 반환한다. 한 묶음은 한 트랜잭션이다. 구독 대상 부재나 ID 충돌로 DB가 거절하면 해당 묶음 전체가 실패한다. 연결이 끊겨 커밋 여부를 모를 때도 SDK가 임의로 재발행하지 않는다. 같은 ID와 입력, 압축 설정을 보관한다.
- `await client.flush()`는 현재 대기 중인 묶음을 즉시 보낸다. 종료 시 `await client.close()`로 남은 발행과 실행 중인 `processEvents`를 마무리한다. 커밋 전 프로세스가 죽으면 메모리의 요청은 사라질 수 있다.
- `processEvents`는 한 번 인수하고, 건마다 콜백을 실행한 뒤 성공 건은 묶어 완료 확인하고 실패 건은 사유별로 묶어 보고한다. 기본 동시 실행 수는 1이다. 실패가 있으면 정산을 시도한 뒤 `AggregateError`를 반환한다. 이때 이미 성공한 외부 작업을 직접 다시 실행하지 않는다. 처리 시간은 그룹의 완료 기한 내로 맞춘다. `consumeEvent`는 한 건만 인수하며 뒤의 작업까지 미리 인수하지 않는다.

### 압축 방식

| `compression` | 사용 방법과 장점 | 비용과 제약 |
|---|---|---|
| `'pack'` 기본 | `publishEvent`와 `publishEvents`에서 2~64건을 한 번에 압축한다. 반복 필드가 많은 이벤트의 전송량과 저장량이 줄어든다. | 일부만 인수해도 해당 묶음을 모두 받아 해제한다. 한 건이라도 처리 중이거나 실패 보관함에 남으면 묶음이 유지된다. |
| `true` | 각 본문을 따로 압축한다. 한 건씩 읽거나 개별 재시도가 잦을 때 필요한 건만 푼다. | 본문마다 압축과 해제를 반복한다. |
| `'decode'` | 원문과 두 압축 형식을 읽고 원문으로 발행한다. 전환 기간에 사용한다. | 새 발행의 저장량을 줄이지 않는다. 예약된 접두사가 있는 원문에 주의한다. |
| `false` | 압축·해제 없이 원문을 그대로 보낸다. CPU 비용이 작다. | 압축 본문을 해석할 수 없으므로 원문 전용 큐에 사용한다. |

- 통합 압축은 큐 ID, 이벤트 종류, 예약 시각과 만료 기간이 같은 건만 묶는다. 일반과 예약을 섞지 않는다. 명시적 `publishEvents`는 최대 1,000건을 한 번에 커밋한다. 65건이 남으면 63건과 2건으로 나눈다. 한 요청에 다른 종류나 시각이 섞이거나, 한 묶음이 압축 전 16MiB를 넘거나, 지문 전송 비용까지 반영해 절감 효과가 없으면 요청 전체에 개별 방식을 적용한다.
- `putOne`, `enqueue`, `sendAt`과 기존 블록 API는 각 본문을 독립적으로 압축한다. 텍스트 API는 압축 후 문자열 변환 비용까지 반영한다. `compression: { mode: 'pack', level: 1, thresholdBytes: 512, minSavingsBytes: 32, maxBytes: 16777216 }`으로 조정할 수 있다. 객체에서 `mode`를 생략하면 기존처럼 개별 압축한다. 압축 대상이 512바이트보다 작거나 절감량이 32바이트에 못 미치면 기본적으로 원문을 유지한다. `maxBytes`는 복원된 한 건의 한도다.
- DB는 압축을 풀지 않는다. SDK가 원문에서 계산한 SHA-256 지문으로 압축 방식이 달라져도 같은 이벤트의 중복을 가린다. 압축 발행 권한은 신뢰하는 서버에만 부여한다. 본문은 같은 묶음의 모든 멤버를 읽어도 되는 워커에게만 전달한다. 접근 범위가 다른 고객사는 큐와 접근 권한을 분리한다.
- 부분 중복 또는 과거 형식의 지문을 만나 DB가 `AQ001`로 전체 요청을 취소하면 SDK는 개별 본문으로 한 번 다시 검사한다. 같은 ID의 내용이 바뀌면 전체 묶음이 거절된다. 커밋 여부가 불명확한 연결 오류에는 재전송하지 않는다.
- 실제 처리량을 높이려면 한 워커가 `consumeEvents` 또는 `processEvents`로 최대 64건씩 가져오게 한다. SDK는 한 응답에 포함된 각 묶음을 한 번만 해제한다. 개별 성공 여부와 재시도, 실패 보관함, 소비량 한도는 메시지별로 유지한다.

### 기존 서비스 전환

1. 기존 DB에서는 [업그레이드](../storage.md)를 적용하고 아래 실행 권한을 추가한다. 구버전 SDK의 동작을 유지하려면 `autoBatch: false, compression: false`를 명시한다.
2. 기존 원문이 예약된 접두사(바이너리 `895047510d0a1a0a` 또는 텍스트 `~pqz1:`)로 시작하면 전환 전에 처리한다. 기존 압축 설정이 있다면 해당 설정을 보관한다. 0.12의 압축 후 지문은 동일한 압축 결과가 있어야 재시도할 수 있다. 기존 S1 및 텍스트·블록 경로도 저장 바이트가 바뀌면 충돌할 수 있다.
3. 모든 워커에 새 SDK와 `compression: 'decode'`를 먼저 배포한 뒤 발행자를 기본 설정으로 전환한다. 기존 발행에서 쓰던 `maxBytes`가 더 크다면 개별 읽기 한도도 맞춘다. 원문 전용으로 되돌릴 때는 발행부터 바꾸고 압축된 예약·실패 보관함까지 모두 처리한 뒤 해제 기능을 끈다.

### 서비스 계정 권한

기존 서비스 계정이 `aq` 스키마를 사용할 수 있어야 한다. 기존 완료·실패 권한은 [소비 그룹 안내](../consumer-groups.md)를 따른다. 아래 두 번째 부여문은 전체 설치에서만 필요하다. 실패 보관함을 읽는 권한은 운영자에게만 부여한다.

```sql
GRANT EXECUTE ON FUNCTION
  aq.publish_events_mask(bigint,uuid[],text[],bytea[],timestamptz[],interval),
  aq.publish_encoded_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,bytea[]),
  aq.publish_frame(bigint,uuid[],text,bytea[],bytea,timestamptz,interval),
  aq.publish_frames(bigint,uuid[],text,bytea[],bytea[],timestamptz,interval),
  aq.s1_put_batch(bigint,uuid[],bytea[],timestamptz[],interval)
  TO queue_publisher;

GRANT EXECUTE ON FUNCTION
  aq.enqueue_once_mask(bigint,uuid[],text[],interval),
  aq.send_at_batch(bigint,uuid[],bytea[],timestamptz,interval),
  aq.send_at_batch(bigint,uuid[],bytea[],timestamptz[],interval)
  TO queue_publisher;

GRANT EXECUTE ON FUNCTION aq.consume_events_wire(bigint,text,integer,boolean,text)
  TO queue_worker;
GRANT USAGE ON SCHEMA aq TO queue_operator;
GRANT EXECUTE ON FUNCTION aq.consumer_dead_letters_wire(bigint,text,integer)
  TO queue_operator;
```

SQL에서 `publish_events_mask`, `s1_put_batch`, `enqueue_once_mask`는 입력 순서대로 등록 성공 여부를 담은 `boolean[]`을 반환한다. `send_at_batch`는 신규 건의 1부터 시작하는 위치 목록을 반환한다. 단건과 같은 큐 ID 및 중복 방지 이력을 사용한다. S1 벌크는 1~1,000건을 받으며 기간은 월·연 단위가 없는 양의 간격으로 설정한다.

## 0.11.0 소비 그룹과 이벤트 구독

하나의 이벤트를 로그 저장, 웹훅, 발송이 각자 처리할 때 사용한다. PostgreSQL에 본문을 한 번 저장하고 구독 그룹마다 진행 상태를 기록한다. 같은 그룹의 워커들은 작업을 나눠 맡는다. `worker`는 장애 추적에 쓰는 이름이다. 구독은 큐 ID와 그룹 이름으로 구별한다.

먼저 관리자가 큐에 그룹을 등록한다. 같은 설정으로 다시 호출하면 기존 그룹 ID를 `bigint`로 돌려준다. 기존 설정과 다르면 오류가 발생한다.

```ts
import { Queue, type DeliveredEvent } from 'pgque-aurora';

const lane = 42n;
const admin = new Queue({ connectionString: process.env.ADMIN_DATABASE_URL });
try {
  await admin.createConsumerGroup(lane, 'archive', { required: true });
  await admin.createConsumerGroup(lane, 'sender', { filters: ['message.send_requested'] });
  await admin.createConsumerGroup(lane, 'webhook', {
    filters: ['message.delivered', 'message.failed', 'campaign.*'],
    maxRetries: 3, retryDelayMs: 1000, retryMaxMs: 30000,
    capacity: 500, windowSeconds: 1,
  });
} finally {
  await admin.close();
}
```

- 기본 필터 `['*']`는 모든 유형을 받는다. `campaign.*`는 `campaign.started`와 `campaign.sms.sent`에 일치한다. 필터는 최대 256개이며 여러 개가 일치해도 그 그룹에 한 건만 배정된다. `setConsumerFilters(lane, group, [])`는 새 배정을 중단한다. 필터 변경은 이미 발행한 예약 건을 포함해 기존 배정에 영향을 주지 않는다.
- `pauseConsumerGroup(lane, group)`은 신규 인수만 멈춘다. 발행, 이미 인수한 작업의 완료 기한, 유효기간은 계속 진행된다. `resumeConsumerGroup(lane, group)`으로 재개한다.
- `setConsumerRate(lane, group, 500, 1)`은 그룹 내 워커 전체의 초당 인수를 500건으로 제한한다. `null`로 한도를 해제한다. 큐에 연결된 고객사·채널·캠페인 한도도 그룹별 인수와 재시도마다 차감한다.

### 발행

일반·예약 모두 `publishEvent` 또는 `publishEvents`로 발행한다. 기존 `putOne`, `sendAt` 등은 소비 그룹에 배정되지 않고 중복 이력도 따로 관리된다. 발행 전에 각 이벤트의 고유 번호(UUID)를 저장하고, 응답을 받지 못하면 같은 번호와 내용으로 다시 요청한다.

```ts
const queue = new Queue({ pipelineDepth: 8 });

async function publish(requestId: string, resultId: string, at: Date, payload: Buffer) {
  const added = await queue.publishEvents(lane, [
    { eventId: requestId, type: 'message.send_requested', payload, scheduledAt: at },
    { eventId: resultId, type: 'message.delivered', payload },
  ], 3600000);
  return added;
}
```

예약 건은 `scheduledAt`부터, 즉시 발행 건은 등록부터 유효기간(`ttlMs`)을 계산한다. 생략하면 만료되지 않는다. 한 번에 1~1,000건을 보낼 수 있다. 신규 이벤트 중 구독자가 없는 유형이 있거나 요청 안에서 UUID가 겹치면 전체 발행이 취소된다. 단건은 새로 저장했으면 `true`, 벌크는 새로 저장한 건수를 반환한다. 이미 등록한 UUID의 큐, 유형, 본문, 예약 시각이 달라지면 오류가 발생한다.

### 인수와 완료 처리

워커는 외부 처리가 성공한 뒤에 해당 시도의 확인 번호(`receipt`)로 완료를 알린다. 다음 함수의 `deliver`에는 실제 웹훅 전송 함수를 넣는다. `scheduled`를 `true`로 호출하면 예약 시각이 지난 건을 인수한다. 일반 건과 예약 건을 모두 처리하려면 두 모드를 각각 호출한다.

```ts
async function handleWebhook(deliver: (event: DeliveredEvent) => Promise<void>, scheduled = false) {
  const event = await queue.consumeEvent(lane, 'webhook', { scheduled, worker: 'hook-1' });
  if (!event) return;
  try {
    await deliver(event);
  } catch {
    if (!await queue.failEvent(lane, 'webhook', event.receipt, 'delivery failed')) {
      throw new Error('Failure receipt no longer valid');
    }
    return;
  }
  if (!await queue.ackEvent(lane, 'webhook', event.receipt)) {
    throw new Error('ACK receipt no longer valid');
  }
}
```

- 완료 확인(ACK)의 기본 기한은 15분(`ackTimeoutMs`)이다. 실패 또는 시간 초과 시 기본적으로 실패 보관함(DLQ)으로 보낸다. `maxRetries`를 1~100으로 설정하면 첫 시도 이후 그 횟수까지 재시도한다. 대기 시간은 기본 1초부터 두 배씩 늘어나며 기본 상한은 5분이다. 재시도마다 새 확인 번호가 발급된다. 외부 요청에 성공한 직후 워커가 중단될 수 있으므로 수신처도 이벤트 UUID로 중복을 차단해야 한다.
- `consumeEvents(lane, group, limit, options)`는 최대 1,000건을 반환한다. 성공한 건은 `ackEvents(lane, group, receipts)`, 같은 이유로 실패한 건은 `failEvents(lane, group, receipts, reason)`으로 묶는다. 결과는 유효한 확인 번호 수다. 요청 수보다 작으면 만료됐거나 다른 그룹 또는 시도의 번호가 섞였는지 확인한다. 오류 설명은 UTF-8 기준 1~2,048바이트다.
- `deadLetters(lane, group, limit)`에서 실패 원인과 원문을 확인한다. 운영자는 만료되지 않은 건의 `eventId`로 `redriveEvent`를 호출해 해당 그룹에서만 첫 시도부터 다시 처리하거나 `discardEvent`로 폐기할 수 있다. 여러 건은 `redriveEvents`, `discardEvents`에 UUID 배열을 넣는다.
- `required: true`이면 인수 전 만료된 건도 DLQ에 남는다. 로그 그룹은 S3 저장이 끝난 뒤에만 ACK한다. 미해결 DLQ가 있으면 원본이 계속 보관된다. 모든 그룹 처리가 끝나면 DB 관리 작업이 원문을 지우고 중복 확인용 이력을 기본 24시간 보관한다. 이력이 삭제되면 같은 UUID로 새 발행이 가능하다.

프로세스 종료 시 `await queue.close()`를 호출한다. `pg_cron`을 사용하면 DB가 시간 초과와 정리를 처리한다. 수동으로 한 차례 처리할 때는 관리자 연결에서 `maintainConsumerEvents()`를 호출한다. 이 호출은 중복 확인용 이력을 삭제하지 않는다.

## 0.10.0 큐 ID와 대규모 그룹 조회

모든 큐 ID 인수는 `LaneId`(`number | bigint`)를 받는다. PostgreSQL의 `BIGINT` 범위는 −9,223,372,036,854,775,808부터 9,223,372,036,854,775,807까지다. 일반·예약, 단건·벌크, 그룹 관리에서 같은 범위를 쓴다. 메시지 UUID, 내용의 바이너리 형식, 완료 확인 번호는 그대로다.

- 기존 숫자 ID는 `Number.isSafeInteger(id)`가 참이면 그대로 사용한다. 예를 들어 `2147483648`은 유효하다. 자바스크립트에서 인접한 정수를 구별할 수 없는 범위의 `number`, 소수, 64비트 범위 밖의 `bigint`는 DB로 보내기 전에 거절한다.
- 큰 ID는 처음부터 `9007199254740993n` 또는 `BigInt("9007199254740993")`로 만든다. 이미 반올림된 `number`를 `BigInt`로 바꿔도 원래 ID는 복구되지 않는다. JSON에는 `String(id)`로 저장하고 읽을 때 `BigInt`로 변환한다.
- `groupLanes(key)`와 `maintainGroups()`의 `laneId`는 안전한 범위에서 `number`, 그 밖에서 `bigint`로 반환한다. TypeScript에서 반환값을 `number[]`나 `number`로 지정했던 코드는 `LaneId[]`나 `LaneId`로 변경한다. 서로 다른 타입의 ID를 비교할 때는 `BigInt(a) === BigInt(b)`처럼 통일한다.

그룹 전체 목록은 `groupLanes(key)` 한 번으로 읽는다. 연결된 큐가 많으면 `{ limit, after }`로 한 번에 1~10,000개만 읽어 앱의 메모리 사용량을 줄일 수 있다. 요청 횟수는 늘어난다. 첫 호출에서는 `after`를 생략하고 다음부터는 직전 페이지의 마지막 ID를 넣는다. 숫자 오름차순으로 이 ID보다 큰 항목을 가져온다. 각 페이지를 독립적으로 조회하므로 조회 도중 연결이 바뀌면 페이지별 결과의 기준 시점이 달라진다.

```ts
import { Queue, type LaneId } from 'pgque-aurora';

const admin = new Queue({ connectionString: process.env.ADMIN_DATABASE_URL });
try {
  let after: LaneId | undefined;
  for (;;) {
    const ids = await admin.groupLanes('customer:A', { limit: 1000, after });
    if (!ids.length) break;
    console.log(ids.map(String));
    after = ids.at(-1);
  }
} finally {
  await admin.close();
}
```

### 한 그룹에 속한 큐가 많을 때

그룹 한도는 모든 소비자가 함께 사용한다. `configureGroupScale(key, quantum)`을 켜면 조건을 충족하는 큐들이 **그룹당 16개 슬롯**을 공유한다. 슬롯은 그룹 전체 한도에서 처리 가능 건수를 미리 받아 두는 DB 저장 공간이다. 예를 들어 초당 한도가 10만 건이면 16개 슬롯을 합쳐서 초당 10만 건이다. `quantum`은 슬롯을 보충할 때 요청하는 메시지 수다.

공유 슬롯을 사용하려면 큐의 한도 키(`quota_keys`)가 해당 그룹 하나뿐이고 큐별 `aq.configure_scale`을 설정하지 않은 상태여야 한다. 이때 일반·예약 단건 `turnOne`, 일반 단건 `turnShard`, 일반·예약 벌크 `turnBlockShard`가 공유 슬롯을 사용한다. 여러 한도 키가 있거나 큐별 사전 확보가 설정된 경우에도 그룹 전체 한도는 유지되고 기존 방식으로 허용량을 차감한다.

```ts
// 이미 등록한 그룹에 관리자 연결로 적용한다.
await admin.configureGroupScale('customer:A', 256);
// 기본 동작으로 되돌릴 때는 await admin.configureGroupScale('customer:A', 0)을 호출한다.
```

- 기본값 `0`은 그룹 단위 사전 확보를 끈다. 슬롯에 남은 허용량이 생기지 않지만 동시에 많은 워커가 그룹 한도를 갱신하면 대기가 늘 수 있다.
- `1`부터 `65536`까지의 정수로 켠다. 시작값은 `256`을 권장한다. 값이 크면 그룹 전체 한도를 갱신하는 횟수가 줄지만 일부 슬롯에 남은 허용량을 다른 슬롯이 바로 쓰지 못할 수 있다. 남은 그룹 한도가 `16 × quantum`보다 적으면 새로 사전 확보하지 않는다. 한도가 작거나 작업이 특정 슬롯에 몰리면 더 작은 값을 사용한다.

이 설정은 DB의 한도 차감 방식에만 영향을 준다. 앱은 메시지를 한 건씩 처리할 수 있다. `groupInfo(key)`가 반환하는 `used`에는 슬롯에 미리 배정한 허용량도 포함될 수 있다.

## 0.8.0 그룹별 장기 정지

그룹 설정은 관리자 연결에서 호출한다. 고객사·채널·캠페인을 일시정지하면 즉시 새 작업 인수가 중단된다. 정지 후 **기본 1시간**이 지나면 DB 관리 작업이 대기 메시지를 활성 인덱스에서 점진적으로 제외한다. 활성 인덱스는 워커가 인수할 메시지를 빠르게 찾는 데 쓰는 자료 구조다. DB에 저장된 본문과 중복 방지 기록은 유지된다. 정지 중에도 만료 시간과 기존 작업의 완료 기한은 계속 흐른다.

아래 예시는 이미 등록한 세 그룹에 각기 다른 정책을 적용한다. 설정의 시간 단위는 **초**다.

```ts
import { Queue, type GroupHibernation } from 'pgque-aurora';

const admin = new Queue({ connectionString: process.env.ADMIN_DATABASE_URL });
try {
  await admin.setGroupHibernation('customer:A');           // 기본 1시간으로 설정
  await admin.setGroupHibernation('channel:push', null);   // 이 그룹은 장기 정지 비활성화
  await admin.setGroupHibernation('campaign:A:42', 1800);  // 30분
  await admin.pauseGroup('campaign:A:42');
  const info: GroupHibernation | null = await admin.groupHibernation('campaign:A:42');
  console.log(info?.state, info?.phase, info?.dueAt);
  // 나중에 발송을 재개할 때 await admin.resumeGroup('campaign:A:42') 호출
} finally {
  await admin.close();
}
```

- `setGroupHibernation(key, afterSeconds?)`는 0~2,147,483,647의 정수 초 또는 `null`을 받는다. `0`은 다음 관리 작업부터 전환할 수 있다는 의미다. `null`은 이 그룹의 장기 정지를 비활성화한다. 이미 장기 정지된 경로는 관리 작업이 복구한다. 일시정지 상태는 유지되므로 새 작업 인수를 허용하려면 `resumeGroup`도 호출한다. 같은 경로를 차단하는 다른 그룹이 남아 있으면 그 규칙도 적용된다.
- `groupHibernation(key)`는 해당 그룹이 없으면 `null`을 반환한다. `afterSeconds`는 설정값이다. `pausedAt`과 `dueAt`은 각각 DB가 기록한 정지 시각과 전환 가능 시각으로, 해당 시각이 없으면 `null`이다. `lanes`, `sleeping`, `pending`은 연결된 전체 경로 수, 장기 정지 완료 경로 수, 전환이나 복구가 필요하거나 진행 중인 경로 수를 각각 `bigint`로 제공한다.
- `state`는 그룹의 발행·인수 규칙, `phase`는 관리 진행 상황이다. `HIBERNATING`은 전환 중, `HIBERNATED`는 장기 정지 완료, `RESUMING`은 복구 중이다. 이 세 값은 조회 전용이다. 재개하면 복구한 작업부터 예약 시각과 만료, 모든 그룹의 속도 제한을 확인한 뒤 인수를 허용한다.

### 관리 작업 호출

**전환과 복구에는 주기적인 SQL 관리 작업이 필요하다.** SDK는 자체 타이머를 시작하지 않는다. 기존 정기 관리 작업에서 이미 호출 중이라면 SDK에서 추가로 실행할 필요가 없다. 직접 호출할 때는 관리 권한이 있는 연결에서 아래와 같이 한 번에 처리할 양과 반복 횟수를 제한한다.

```ts
import { Queue } from 'pgque-aurora';

async function runMaintenance(admin: Queue) {
  for (let i = 0; i < 10; i++) {
    const step = await admin.maintainGroups(1000);
    if (step === null) break;
    console.log(step.laneId, step.phase, step.changed);
  }
}
```

`maintainGroups(limit?)`는 DB 전체에서 처리 가능한 경로 한 곳을 골라 SQL 한 문장을 실행하고 커밋한다. 기본 한도는 1,000행이며 1~10,000행 사이에서 조절한다. 작은 값은 각 작업이 잠금을 유지하는 시간을 줄이는 데 유리하지만 전체 복구에 필요한 호출 수가 늘어난다. 큰 값은 호출 횟수를 줄이는 대신 한 번에 더 많은 데이터를 쓴다. `changed`는 변경한 저장 행 수다. 벌크 한 행에 메시지가 여러 개 들어갈 수 있다. 상태만 바뀌어 `changed`가 0인 경우에도 다음 작업이 남아 있을 수 있다. 현재 처리 가능한 경로가 없으면 `null`을 반환한다. 다음 정기 실행에서 다시 호출한다.

## 0.7.0 고객사·채널·캠페인 그룹

그룹은 여러 경로(`lane`)에 공통으로 적용할 규칙이다. 같은 경로의 일반·예약 메시지와 단건·벌크가 모두 적용받는다. 예를 들어 고객사 A의 푸시 캠페인 42를 경로 42에 연결한다. 한 고객사에 여러 캠페인이 있다면 각각 다른 경로를 사용하고 동일한 고객사 키를 연결한다. 모든 고객사의 푸시를 함께 제한할 때는 채널 키도 공유한다. 캠페인 번호가 고객사별로 겹칠 수 있어 예제에는 고객사 ID를 포함했다.

0.7.0 이상 SQL 설치 후 관리 권한이 있는 별도 연결에서 설정한다. 아래 코드는 이미 만든 경로 42에 적용한다.

```ts
import { Queue, type GroupKey } from 'pgque-aurora';

const admin = new Queue({ connectionString: process.env.ADMIN_DATABASE_URL });
const groups = ['customer:A', 'channel:push', 'campaign:A:42'] as const satisfies readonly GroupKey[];
try {
  await admin.createGroup(groups[0], 100_000, 60); // 고객사 전체에 분당 10만 건
  await admin.createGroup(groups[1], 10_000);      // 푸시 전체에 초당 1만 건
  await admin.createGroup(groups[2], 500);         // 이 캠페인에 초당 500건
  await admin.setLaneGroups(42, groups);

  await admin.pauseGroup(groups[2]);
  await admin.setGroupRate(groups[2], 800, 1);
  await admin.resumeGroup(groups[2]);
  console.log(await admin.groupInfo(groups[2]));
} finally {
  await admin.close();
}
```

발행자와 워커는 기존 API에 경로 번호만 전달한다. 상태와 한도는 SQL이 확인하므로 메시지마다 그룹 설정을 조회할 필요가 없다. 여러 그룹을 연결하면 각 그룹이 허용하는 작업만 진행한다. 예를 들어 캠페인을 재개해도 고객사가 정지 상태라면 새로 인수할 수 없다.

| `setGroupState(key, state)`의 상태 | 새 발행 | 새 인수 |
| --- | --- | --- |
| `ACTIVE` (`resumeGroup`) | 허용 | 한도 내 허용 |
| `PAUSED` (`pauseGroup`) | 허용 | 중단 |
| `DRAINING` | 차단 | 한도 내 허용 |
| `STOPPED` | 차단 | 중단 |
| `CANCELLED` (재개 불가) | 차단 | 중단 |

발행이 차단되면 PostgreSQL 오류 코드 `55000`이 전달된다. 인수가 중단되면 평소 대기 작업이 없을 때와 같은 응답을 받는다. 어느 상태에서든 이미 인수한 작업은 완료 확인(ACK)을 보낼 수 있다. 정지 중에도 메시지 만료 시각과 ACK 기한은 그대로 적용된다.

- `createGroup(key, capacity?, windowSeconds?)`, `setGroupRate(key, capacity, windowSeconds?)`의 단위는 **메시지 수와 정수 초**다. 기본 구간은 1초다. `capacity`는 양의 정수이며 큰 수는 `bigint`를 사용한다. 한도 없이 정지·재개만 하려면 `null`을 지정한다. 구간은 DB 시계에 맞춘 고정 시간대이므로 경계 양쪽에 발송량이 몰릴 수 있다.
- `setLaneGroups(lane, keys)`는 경로에 속한 그룹을 한 번에 교체한다. 빈 배열은 전체 그룹 연결을 해제한다. 개별 연결은 `attachGroup(lane, key)`, 해제는 `detachGroup(lane, key)`를 사용한다. 경로의 기존 대기 메시지에도 변경된 설정이 적용된다.
- `laneGroups(lane)`과 `groupLanes(key)`는 각각 그룹 키와 경로 번호 목록을 반환한다. `groupInfo(key)`는 `{groupKey, state, capacity, windowSeconds, used, holdUntil}`를 반환하며 그룹이 없으면 `null`이다. `capacity`와 `used`는 정밀도를 보존하기 위해 `bigint`로 읽는다. 무제한일 때 `capacity`는 `null`이다. `used`에는 워커가 미리 확보한 허용량도 포함될 수 있다. 시간 구간의 길이를 바꾸면 한도를 중복으로 쓰지 않도록 다음 경계까지 기다릴 수 있다. 대기 중이면 `holdUntil`에서 다시 인수할 수 있는 시각을 확인할 수 있다.
- 개별 관리 호출은 각각 커밋된다. 관리 명령과 앞선 발행의 순서가 중요하면 발행 완료를 먼저 기다린다. SDK가 발행을 모으는 동안 변경한 정책은 실제 SQL 실행 시점에 적용된다.

## 0.6.0 일반·예약 단건 큐

`putOne`은 본문 복사와 비동기 호출 단계를 줄였다. 발행 대기열에 들어갈 때는 호출자의 변경으로 원본이 달라지지 않도록 복사한다. `turnOne`은 UTC 시각을 쿼리 전용 변환기로 처리한다. [설치와 예제](s1.md)를 참고한다. 이력 정리 기본값은 최소 24시간이다. 0.5.1에서 관리 인수를 생략해 무기한 보관했다면 관리 작업을 재개하기 전에 이력 정책을 확인한다.

## 0.5.1 워커 완료 확인 기한

일반·예약 큐의 모든 단건·배치 인수에서 워커가 완료를 확인할 기한은 기본 15분(900,000ms)이다. DB가 인수한 시각부터 계산한다. 기한까지 완료 확인(ACK)이 없으면 실패 보관함(DLQ)에 표시되고 자동으로 재전달되지 않는다. `timeoutMs`에 직접 지정한 값과 기존에 인수한 작업의 기한은 유지된다. 이전 SDK는 기본 30초를 SQL에 직접 전달하므로 새 기본값을 쓰려면 워커의 SDK도 업데이트한다. 메시지의 최초 인수 기한(TTL), DB 연결 대기 시간, 쿼리 제한 시간은 별도로 설정한다.

## 0.5.0 일반·예약 단건 저장소

[단건 전용 API와 SQL 예제](s1.md)

`putOne`, `turnOne`, `ackOne`, `failOne`은 일반과 예약 단건의 고유 번호를 함께 관리한다. 기존 발행 API와 중복 검사 기록은 별개다. 재시도는 반드시 최초 발행 경로로 보낸다. 전용 DB의 최소 설치에는 상위 폴더의 `install-s1.sql`을 사용한다. 이 설치에 필요한 함수는 SQL로 직접 호출할 수 있다.

## 0.4.0 일반·예약 큐 병렬 처리

[경로별 API와 예제](scaling.md) · [발행 파이프라인](pipeline.md) · [동적 워커](workers.md)

`turnShard`와 `turnBlockShard`는 지정한 처리 구역만 조회한다. 워커 전체가 0부터 15까지 모든 번호를 담당하도록 설정한다. 신규 메서드는 선택해서 사용하며 기존 메서드의 호출 방법은 유지된다.

## 0.3.0 단건 전용 경로

```ts
import { Queue } from 'pgque-aurora';

const queue = new Queue({ autoBatch: false, fastSingle: true, max: 4 });
```

- 기본값은 `fastSingle: false`다. 단건 전용 발행에는 자동 벌크를 끈다. SQL을 먼저 설치한 뒤 앱에서 명시적으로 켠다. 이전 SDK와 같은 테이블 및 인수 확인 번호를 쓰므로 옵션을 꺼도 처리 중인 항목을 유지한다.
- 일반 큐는 `enqueue`, `consume`, `turn`을 그대로 쓴다. 예약 큐는 `sendAt`, `consumeScheduled`, `waitScheduled`, `turnScheduled`를 사용한다. 이 옵션을 켠 인스턴스에서 예약 인수량의 기본값은 **1**이다. 아래 일반 큐 예제의 생성자를 위 코드로 바꾸면 된다. 단건 예약은 [예약 워커 예제](scheduled.md)의 `limit` 및 `turnScheduled` 인수량을 1로 설정한다.
- 예약 큐에서 단건 전용 인수는 개별 UUID 방식, 전체 구역 조회, 한 번에 한 건일 때 사용한다. 고정 블록, 구역 지정, 명시적인 다건 요청이나 이전 다건 작업을 완료하는 전환 시에는 기존 SQL을 호출한다. 자동 묶음 발행기와 배치 API에는 변화가 없다.
- 워커는 이전 한 건의 ACK와 다음 한 건의 인수를 결합할 수 있다. 두 작업은 함께 커밋되며 오류가 나면 함께 취소된다. 연결이 끊겨 응답을 잃은 뒤에 다음 일을 임의로 실행하지 않는다. 인수 커밋 뒤 워커가 죽으면 0회 실행될 수 있고, 확인 기한 후 실패 보관함에 표시되며 자동 재전달하지 않는다.
- 발행과 인수 재시도에는 같은 API 계열을 사용한다. 일반 단건의 ID 검사와 예약 단건의 ID 검사는 서로 독립적이다.
- `aq.configure_reserve(lane, 32)`가 이미 설정된 경우 한도에서 확보한 허용량을 일반 단건과 이 경로의 예약 단건이 한 개씩 사용한다. 다른 경로의 공유 한도 갱신과 충돌이 줄지만, 남은 허용량을 다른 경로가 즉시 사용할 수 없다. 사전 확보를 사용하지 않는 경로는 공유 한도를 매번 직접 확인한다. 앱이 한도를 임의로 설정하지 않는다.
- 런타임 역할에는 기존 API 및 스키마 사용 권한과 함께 발행용 `aq.solo_put`, `aq.solo_send_at`, 워커용 `aq.solo_turn`, `aq.solo_scheduled`, `aq.solo_wait_ms`의 실행 권한을 필요한 범위에서 부여한다. 내부 함수나 테이블 쓰기 권한은 필요하지 않다.

## 한 건씩 처리하기

```ts
import { Queue } from './dist/index.js';

const queue = new Queue({ max: 8 });
const lane = 42;

// 재시도할 때도 최초 발행 전에 정한 동일 UUID를 사용한다.
const eventId = 'a08c2225-b69d-4513-90c6-0695b97e1ff0';
try {
  await queue.enqueue(lane, eventId, 'example', 600_000);
  let job = await queue.consume(lane);
  while (job) {
    await handle(job.payload);
    const result = await queue.turn(lane, job);
    if (!result.acknowledged) throw new Error('완료 확인 거절');
    job = result.message;
  }
} finally {
  await queue.close();
}
```

`handle`은 서비스의 업무 함수다. 만료 기한과 완료 대기 시간은 양의 정수 밀리초 단위다. TTL을 생략하면 최초 인수의 만료 기한이 없고, 완료 대기 시간은 기본 15분이다. `enqueue`는 신규 발행에 `true`, 같은 ID와 본문의 재발행에 `false`를 반환한다. 같은 ID로 경로나 본문을 바꾸면 오류가 난다.

`turn(lane, job)`은 이전 한 건의 성공과 다음 한 건의 인수를 함께 커밋해 왕복 한 번을 줄인다. 작업이 없거나 한도를 소진하면 다음 메시지는 `null`이다. 이전 완료와 다음 인수가 같은 트랜잭션에 들어가므로 다음 인수가 실패하면 이전 완료도 되돌려진다. 수신과 완료를 따로 커밋할 때는 `consume(lane)`, `ack(job.eventId, job.receipt)`를 사용한다. 작업 실패가 확인되면 `fail(job.eventId, job.receipt, errorText)`를 호출한다.

완료 응답을 잃으면 동일한 확인 번호로 `ack` 또는 `turn`만 재시도한다. 이미 성공한 `turn`을 같은 확인 번호로 재요청하면 `acknowledged: true`, `message: null`을 받는다. 인수 후 실행 전에 워커가 종료되면 실제 실행은 0회일 수 있다. 인수된 작업은 재전달되지 않으며 기한 내 결과가 확인되지 않으면 `aq.once_dlq`에 표시된다.

## 배치 처리하기

**각 업무의 UUID가 있는 경우**에는 `enqueueBatch(lane, eventIds, payloads, ttlMs)`, `consumeBatch(lane, limit, timeoutMs)`, `ackBatch(eventIds, receipts)`를 사용한다. 각 배열은 1~10,000건이며 ID는 하이픈이 있는 표준 UUID 문자열이다. 여러 번 발행하면서 묶음 구성을 바꿔도 각 ID별로 중복이 차단된다. 완료에는 성공한 ID와 해당 확인 번호만 같은 순서로 전달한다. 발행과 완료는 각각 새로 등록된 건수와 유효한 완료 건수를 반환한다. 개별 이력과 인덱스 갱신 비용이 발생한다.

**발행 묶음을 고정할 수 있는 경우**에는 1~1,000개의 바이너리 본문을 블록으로 발행한다. 블록 ID와 0부터 시작하는 원래 위치가 메시지의 고유 키다. 한도에 따라 워커가 일부 구간만 받을 수 있다. 재시도할 때마다 같은 ID, 같은 순서, 같은 내용을 유지한다. 같은 메시지가 다른 블록에 들어가면 별개 업무로 처리된다. 이 기능은 블록 단위로 중복을 확인하고 완료를 기록하므로 DB 쓰기가 줄어든다.

```ts
const blockId = 'a0158957-7549-453d-b5e9-657b26c5b903';
await queue.enqueueBlock(lane, blockId, [Buffer.from('A'), Buffer.from('B')], 600_000);
const range = await queue.consumeBlock(lane, 1000);
if (range) {
  for (let i = 0; i < range.count; i++) {
    await handleBinary(range.body(i), range.blockId, range.first + i);
  }
  if (!await queue.ackBlock(range)) throw new Error('구간 완료 확인 거절');
}
```

전체 구간이 성공한 경우에만 `ackBlock`을 호출한다. 부분 성공을 개별 기록하려면 각 처리 직후 `ackItem(range, i)`, `failItem(range, i, errorText)`를 호출한다. 두 메서드와 `body(i)`는 받은 구간의 첫 항목을 0으로 센다. 미확인 항목은 `aq.block_dlq`에서 조회한다.

발행 시 배열 전체를 PostgreSQL의 바이너리 입력 형식으로 한 번에 만든다. 수신 시 pg가 한 구간의 `bytea`를 한 번 해독하며, `body(i)`는 구간 버퍼를 공유하는 뷰를 반환한다. 일부 항목을 오래 보관하려면 `Buffer.from(range.body(i))`로 해당 항목만 복사해 원래 버퍼를 해제할 수 있게 한다.

## 한 건씩 호출하고 DB에 모아 보내기

`queue.buffered`는 최초 UUID를 유지하면서 여러 발행 호출을 모아 한 번에 커밋한다. 워커가 메시지별로 처리 함수를 호출하고 구간 전체가 성공하면 완료를 한 번에 기록한다. 각 업무가 어느 묶음에 들어갈지 미리 고정할 필요가 없다. 각 호출의 응답을 기다린 뒤 다음 발행을 시작하면 그 사이에 모일 다른 요청이 없으므로 아래와 같이 제한된 수의 요청을 동시에 보낸다.

```ts
const channel = queue.buffered(42, {
  maxItems: 256, maxWaitMs: 2, ttlMs: 600_000,
});
try {
  // records는 이미 발행 전 고유 UUID와 Buffer 본문을 가진 최대 256개 업무다.
  const sends = records.map(({ eventId, body }) => channel.enqueue(eventId, body));
  const results = await Promise.all(sends);
  const handled = await channel.process(async (eventId, body) => {
    await handleBinaryMessage(eventId, body);
  });
} finally {
  await channel.close();
}
```

- `enqueue`는 입력 버퍼를 즉시 복사하고 DB가 커밋한 뒤 신규 발행이면 `true`, 중복이면 `false`를 반환한다. 같은 ID를 다른 경로나 본문에 재사용하면 해당 묶음 전체가 취소된다. 연결 장애 등으로 결과가 불확실한 발행은 같은 UUID와 본문으로 재시도한다. 발행 전 로컬 대기 중인 입력은 프로세스가 종료되면 유실될 수 있다. TTL은 DB의 발행 문장 시작 시점부터 센다.
- 기본 256건이 모이거나 첫 항목부터 기본 2ms 타이머가 작동하면 DB에 전송한다. 연결 대기, 이벤트 루프 지연과 DB 응답 시간은 추가된다. `maxItems`는 1~1,000건이며, 진행 중인 발행까지 포함한 허용량은 `maxPending`(기본 `maxItems × 4`)과 `maxPendingBytes`(기본 64MiB)로 정한다. 한도를 넘으면 새 발행 호출이 `RangeError`로 거절된다. 진행 중인 발행을 기다리고 나서 같은 업무를 다시 제출한다.
- `process`는 한 번에 최대 한 구간을 인수하고 각 메시지를 순서대로 처리한다. 반환값은 확인한 건수이며, 0은 지금 인수할 항목이 없다는 뜻이다. 타이머는 구간을 인수한 시점부터 모든 항목에 적용되므로 구간 전체를 처리할 시간을 고려한다. 처리 함수가 예외를 던지면 나머지 항목까지 처리한 후 성공한 항목에는 ACK를 보내고 실패한 항목에는 오류를 기록한다. 실패가 있으면 `AggregateError`로 알려 준다. 확인 전에 프로세스가 종료되면 해당 구간의 미확인 작업이 기한 후 `aq.block_dlq`에 표시된다. 이미 인수한 구간은 재전달하지 않는다.
- 한 채널에서는 한 번에 한 `process`만 실행한다. `flush()`는 대기 중인 발행을 즉시 전송하고 이미 수락한 발행 결과를 기다린다. 각 발행 Promise에서도 오류를 처리한다. 워커의 처리 함수가 반환된 뒤 `channel.close()`로 채널을 닫고, 프로세스 종료 시 `queue.close()`로 열린 채널과 연결을 정리한다.
- 단건과 UUID 배치의 `aq.once_job`, 버퍼 발행의 `aq.buffered_event`, 고정 블록의 `aq.once_block`은 각자의 기준으로 중복을 검사한다. 각 업무와 모든 재시도를 같은 방식으로 라우팅한다.
