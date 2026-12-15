# DB 용량과 부하에 맞춰 동시 인수 조절하기

`runWorkers`는 한 프로세스에서 한 처리 경로의 16개 구역을 순환하며 동시에 실행할 콜백 수를 정한다. 각 콜백은 한 구역에서 작업을 인수해 처리하고, ACK(완료 확인)가 성공하면 완료한 메시지 수를 반환한다. 비어 있으면 0을 반환한다. 전용 DB 테이블로 복사하거나 한꺼번에 메시지를 모으는 단계는 없다.

| 실행 방식 | 이점 | 주의점 |
|---|---|---|
| `runWorkers` | 종료·동시 실행 수 변경 중에도 16개 구역을 모두 방문한다. 느린 구역은 진행 중인 작업 하나만 점유한다. | 프로세스 안의 비동기 작업 수만 조절한다. CPU가 많이 필요한 앱에는 여러 프로세스가 필요할 수 있다. |
| `workerShards(id, count)` | 여러 프로세스에 구역을 겹치지 않게 나눠 지정할 수 있다. | 모든 프로세스가 같은 총수를 사용해야 한다. 한 프로세스가 멈추면 담당 구역의 처리가 지연된다. |

## 일반 큐

스키마 소유자가 경로와 다차원 한도를 설정하고 해당 경로에 `aq.configure_scale(42,32)`를 적용한 예다. `32`는 구역마다 한도를 충전할 때 미리 확보할 수 있는 허용량의 기준이다. 미리 확보한 만큼 다른 구역이 바로 사용할 수 있는 수량은 줄어든다. 각 콜백에서는 한 건만 인수한다.

```ts
import { Queue, runWorkers } from 'pgque-aurora';

async function serve(
  handle: (eventId: string, payload: string) => Promise<void>,
  load: () => { capacity?: number; backlog?: number },
  workersPerUnit: number,
) {
  const queue = new Queue({max: 8});
  const lane = 42;
  const stop = new AbortController();
  const shutdown = () => stop.abort();
  process.once('SIGTERM', shutdown);
  try {
    await runWorkers(async shard => {
      const {message} = await queue.turnShard(lane, shard, null);
      if (!message) return 0;
      await handle(message.eventId, message.payload);
      if (!await queue.ack(message.eventId, message.receipt)) throw new Error('완료 확인 실패');
      return 1;
    }, {
      min: 1, max: 8, initial: 2, signal: stop.signal,
      readLoad: load, workersPerUnit,
      intervalMs: 1000, targetLatencyMs: 25, idleMs: 25,
    });
  } finally {
    process.off('SIGTERM', shutdown);
    await queue.close();
  }
}
```

## 예약 큐

같은 실행 루프의 콜백만 다음처럼 바꾼다. 예시는 메시지별 고유 번호(UUID)가 있는 텍스트 본문을 사용한다. 일반 큐와 예약 큐는 각각의 루프에서 처리한다. 두 루프가 연결 풀을 공유하면 동시에 실행할 콜백 수의 합을 기준으로 연결 수를 조절한다.

```ts
async (shard: number) => {
  const {group} = await queue.turnBlockShard(lane, shard, null, {
    scheduled: true, buffered: true, limit: 1,
  });
  if (!group) return 0;
  const eventId = group.eventId(0);
  if (!eventId) throw new Error('예약 메시지 ID 누락');
  await handle(eventId, group.body(0).toString('utf8'));
  if (!await queue.ackBlock(group)) throw new Error('예약 완료 확인 실패');
  return 1;
}
```

콜백은 다음 인수 전에 반드시 현재 작업의 완료를 확인한다. 예제처럼 이전 확인 번호에 `null`을 전달하는 방식은 별도의 ACK 왕복 비용이 있지만, 동시 실행 수가 줄 때 미리 인수한 메시지가 남지 않는다. 배치로 처리할 때는 명시적으로 `limit`을 늘려 받은 전 항목을 처리하고 전체 성공 시에만 한 번에 확인한다. 반환값은 완료한 항목 수다.

## 조절 기준과 종료

- `readLoad`가 주는 `capacity`는 쓰기 인스턴스의 실제 용량이나 이 풀에 할당한 CPU 예산이다. 앱이 최근 측정값을 보관해 전달한다. ACU는 Aurora 용량 단위다. `workersPerUnit`은 해당 단위당 허용할 동시 작업 수를 운영 환경에 맞춘 값이다. ACU와 가상 CPU 사이에 고정 비율을 가정하지 않는다. `workersForCapacity(capacity, workersPerUnit, min, max)`는 두 값의 곱을 내림한 뒤 범위 안으로 제한한다. 최소값은 1이다.
- `backlog`는 지금 인수할 수 있는 잔여 수다. 미래 예약이나 이미 만료된 건은 제외한다. `readLoad`를 생략하면 조회 중 작업이 있었던 비율이 70% 이상일 때 추가 인수를 시도한다. 외부 신호가 있을 때는 첫 측정 이후부터 반영하므로 `initial`을 보수적으로 정한다. 값을 반환하지 않는 구간에는 직전 용량 상한을 유지한다.
- 두 구간 연속 수요가 많고 평균 처리 시간이 목표 이하면 동시 실행 수를 약 50% 늘린다. 한 구간을 기다린 뒤 수요가 많은 두 구간에서 평균 초당 완료 수가 증설 직전보다 5% 이상 개선되지 않으면 이전 수준으로 되돌린다. 같은 증설은 용량 상한이 바뀌거나 수요가 줄기 전까지 보류한다. 평균 처리 시간은 빈 조회를 제외하며 앱 처리와 ACK를 포함한다.
- 목표 지연의 125%를 두 구간 연속 넘으면 동시 실행 수를 줄인다. 빈 조회가 많은 상태가 세 구간 지속되면 약 절반으로 줄인다. `onSample(sample, concurrency)`로 초당 완료 수를 계산하려면 `sample.completed * 1000 / sample.elapsedMs`를 사용한다.
- 풀 안에서 한 구역은 콜백 하나만 실행한다. 빈 구역은 `idleMs` 동안 재조회하지 않는다. 여러 프로세스가 같은 구역을 조회하면 서로 DB 잠금을 기다리거나 다른 행으로 건너뛸 수 있다. 프로세스별 부하와 전체 DB 연결 수를 함께 확인한다.
- 종료 신호나 콜백 오류가 발생하면 새 인수를 중단하고 진행 중인 콜백과 측정이 끝날 때까지 기다린다. 처리 중 예외가 나면 자동 재시도하지 않는다. 인수 후 확인되지 않은 메시지는 기한이 지나면 실패 보관함에서 조회한다. 앱 함수와 외부 측정 호출에 적절한 제한 시간을 설정해야 무기한 대기를 피할 수 있다.

## Aurora 쓰기 인스턴스의 ACU 연결

CloudWatch의 [인스턴스별 용량 지표](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-serverless-v2.setting-capacity.html)는 해당 DB 인스턴스의 ACU를 표시한다. 클러스터 평균에는 읽기 인스턴스도 포함된다. 따라서 앱에서 현재 쓰기 인스턴스의 [DBInstanceIdentifier](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/dimensions.html)를 지정한다.

앱에만 `npm install @aws-sdk/client-cloudwatch`를 실행한다. DB와 같은 리전, `cloudwatch:GetMetricStatistics` 권한을 가진 AWS 실행 역할을 사용한다. 아래 함수의 `consume`에는 앞의 일반 또는 예약 큐 콜백을 전달한다.

```ts
import { CloudWatchClient, GetMetricStatisticsCommand } from '@aws-sdk/client-cloudwatch';
import { auroraWriterLoad, runWorkers } from 'pgque-aurora';

export async function serveWithAurora(
  instanceId: string, region: string, signal: AbortSignal,
  consume: (shard: number) => Promise<number>, workersPerUnit: number,
) {
  const cloud = new CloudWatchClient({ region });
  const readLoad = auroraWriterLoad({
    instanceId, fallbackCapacity: 0.5, refreshMs: 60_000, staleMs: 180_000,
    getMetricStatistics: input => cloud.send(
      new GetMetricStatisticsCommand(input), { abortSignal: AbortSignal.timeout(3_000) },
    ),
  });
  try {
    await runWorkers(consume, {
      signal, min: 1, initial: 1, max: 8, workersPerUnit, readLoad,
    });
  } finally {
    cloud.destroy();
  }
}
```

- `auroraWriterLoad`는 [AWS/RDS의 ServerlessDatabaseCapacity](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/Aurora.AuroraMonitoring.Metrics.html)를 60초 구간 평균으로 요청한다. [GetMetricStatistics](https://docs.aws.amazon.com/AmazonCloudWatch/latest/APIReference/API_GetMetricStatistics.html)의 응답 순서와 무관하게 가장 최근의 유효한 값을 쓴다. 집계와 전송에 지연이 있으므로 순간적인 과부하는 워커의 처리 지연과 처리량으로 함께 판단한다.
- 같은 함수를 공유하면 동시 조회는 한 요청으로 합치고, `refreshMs` 동안 결과를 재사용한다. 조회 실패나 누락 시에도 마지막 측정 시각부터 `staleMs`가 지날 때까지 그 값을 쓴다. 첫 조회 실패 또는 만료 시에는 `fallbackCapacity`로 정한 보수적인 ACU를 사용한다. 0 ACU도 유효하며 최소 워커 수는 유지한다. 설정은 `60,000 ≤ refreshMs ≤ staleMs ≤ 3,600,000` 범위의 정수 밀리초다.
- [장애 조치로 쓰기 인스턴스가 바뀌면](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/Aurora.Endpoints.Cluster.html) DB 접속용 클러스터 주소는 새 인스턴스를 가리키지만 이 함수의 인스턴스 ID는 자동으로 바뀌지 않는다. 기존 루프를 종료하고 새 ID로 함수를 다시 만들어 이전 인스턴스의 측정값이 섞이지 않게 한다.
