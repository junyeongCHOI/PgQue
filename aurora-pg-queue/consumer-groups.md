# 이벤트 하나를 여러 소비 그룹에 전달하기

발송, 로그 보관, 웹훅에 같은 이벤트가 필요하면 큐에 작업별 **소비 그룹**을 등록한다. PostgreSQL에 이벤트 본문은 하나만 저장하고, 필터가 맞는 그룹마다 처리 상태를 따로 기록한다. 같은 그룹의 워커들은 일을 나눈다. 한 워커가 인수한 건은 그 시도에서 다른 워커가 가져갈 수 없다. 그룹마다 완료 여부와 재시도 횟수가 독립적이다.

예를 들어 `message.send_requested`를 발송과 로그 그룹에 전달하고, 제공사에서 응답이 오면 별도 ID로 `message.delivered` 또는 `message.failed`를 발행한다. 발송 그룹은 요청만 구독하므로 결과를 받아 다시 발송하지 않는다.

## 적용

새 전용 DB에는 [설치 안내](README.md)를 따른다. 전체 설치와 S1 설치 모두에 소비 그룹의 단건·벌크 API가 포함된다. 기존 표준 aq 0.10~0.12 설치본은 [작업 중지와 이력 설정](storage.md)을 먼저 확인하고 소유자 계정으로 아래 명령을 실행한다. 0.9에서는 [큐 ID 전환](bigint.md)을 먼저 완료한다.

```sh
psql -X -v ON_ERROR_STOP=1 -d 'service=queue_writer' -f upgrade-consumers.sql
```

모듈별로 커밋한다. 중간에 실패하면 원인을 해결한 후 같은 명령을 다시 실행할 수 있다. 모든 모듈이 설치된 뒤 [SDK 0.13](sdk/README.md)을 적용한다. 기존 자동 관리 작업의 이름, 일정과 보관 설정은 유지된다.

기존 발행 함수와 새 이벤트 함수는 구독 대상과 중복 방지 이력을 따로 관리한다. 이미 쌓인 작업을 새 그룹에 배정하지 않는다. 한 업무의 최초 발행과 재전송에는 같은 API와 같은 이벤트 ID를 쓴다. SQL 호출은 쓰기 인스턴스에서 기본 격리 수준인 `READ COMMITTED`로 실행한다.

## 구독 등록

아래 예시는 큐 ID 42를 사용한다. 기존 큐라면 연결된 [고객사·채널·캠페인 한도](groups.md)가 그대로 적용된다.

```sql
INSERT INTO aq.lane(lane_id) VALUES (42) ON CONFLICT DO NOTHING;

SELECT aq.create_consumer_group(42, 'archive',
  p_required => true, p_max_retries => 5);
SELECT aq.create_consumer_group(42, 'sender',
  p_filters => ARRAY['message.send_requested']);
SELECT aq.create_consumer_group(42, 'webhook',
  p_filters => ARRAY['message.delivered','message.failed','campaign.*'],
  p_ack_timeout => interval '2 minutes', p_max_retries => 3,
  p_retry_delay => interval '1 second', p_retry_max => interval '30 seconds',
  p_capacity => 500, p_window => interval '1 second');
```

- 그룹은 큐 ID와 이름으로 구분한다. 같은 설정으로 재등록하면 기존 ID를 돌려준다. 다른 설정을 덮어쓰지 않는다.
- 필터는 이벤트 유형과 대소문자를 구분해 비교한다. `*`는 전체, `campaign.*`는 `campaign.started`와 `campaign.sms.sent` 등에 맞는다. 필터가 여럿 일치해도 그룹에 한 건만 배정한다. 필터는 그룹당 최대 256개다.
- 발행 시 구독 대상을 확정한다. 예약 후에 필터를 바꾸거나 새 그룹을 등록해도 기존 배정은 유지된다. 어떤 그룹에도 맞지 않는 새 이벤트가 있으면 발행 요청 전체가 취소된다.
- `p_required`를 켜면 인수 전에 만료된 작업도 실패 보관함에 남긴다. 로그 워커는 S3에 저장이 끝난 뒤에만 완료를 알려야 한다. 큐 자체는 S3나 외부 API를 호출하지 않는다.

## 발행과 인수

아래 SQL 예시는 원문을 직접 발행하고 인수하는 경우다. SDK 0.13은 기본적으로 같은 큐·이벤트 종류·예약 시각·유효기간의 본문을 최대 64건씩 통합 압축한다. 압축된 큐는 [SDK의 압축 지원과 권한 설정](sdk/README.md)을 먼저 적용한다.

SQL에서 직접 연동할 때 `aq.consume_events_wire`와 `aq.consumer_dead_letters_wire`는 기존 결과 뒤에 `frame_id`, `frame_index`, `frame_data`를 반환한다. 통합 본문은 같은 결과 안에서 묶음 ID당 한 번 들어 있다. 각 멤버는 0부터 시작하는 위치로 찾는다. 묶음 ID가 없으면 개별 본문을 해제한다. 기존 인수·실패 조회 함수는 통합 본문을 만나면 `0A000`으로 작업을 취소한다. 개별 압축은 기존 함수에서 압축 바이트 그대로 반환된다.

한 묶음의 인수는 전체 또는 일부만 가능하다. 요청한 개수는 상한이며 여러 묶음을 채워서 반환한다는 보장은 없다. 완료·실패·한도는 인수한 메시지 단위로 적용된다. 압축된 묶음은 부분 인수에도 전부 전송되므로 서비스 내부의 신뢰하는 워커만 사용한다.


```sql
SELECT aq.publish_event(42, '9044a380-c7a3-4caa-829c-0143ac75bd37',
  'message.send_requested', convert_to('{"campaign":17}', 'UTF8'),
  NULL, interval '1 hour');

SELECT aq.publish_events(42,
  ARRAY['795cf9e2-66f1-4724-ae7b-306f68cbc396','b5474768-b925-429f-bf97-b492965fa41e']::uuid[],
  ARRAY['message.delivered','campaign.started'],
  ARRAY[convert_to('{"message":18}', 'UTF8'),convert_to('{"campaign":19}', 'UTF8')],
  ARRAY[NULL, '2030-05-01 09:00:00+09'::timestamptz], interval '1 day');

SELECT * FROM aq.consume_events(42, 'sender', 1, false, 'sender-01');
SELECT * FROM aq.consume_events(42, 'archive', 64, false, 'archive-01');
SELECT * FROM aq.consume_events(42, 'webhook', 64, true, 'webhook-01');
```

- 단건은 새로 등록하면 `true`, 벌크는 새 원본 수를 반환한다. 하나의 벌크는 1~1,000건이다. 배열 길이를 맞춘다. 요청 내 중복 ID는 오류다. 예약 배열을 생략하거나 항목에 NULL을 주면 즉시 발행한다. 유효기간(TTL)은 일반 건의 발행 시각 또는 예약 건의 예약 시각부터 계산한다.
- 이벤트 ID(UUID)는 모든 소비 그룹용 큐에서 고유해야 한다. 같은 큐·유형·본문·예약 시각으로 재요청하면 기존 등록을 유지한다. 다른 내용에 같은 ID를 쓰면 오류가 난다. 재요청으로 TTL을 바꿀 수 없다.
- 인수 함수의 네 번째 인수는 일반이면 `false`, 예약이면 `true`다. 두 종류를 모두 처리하려면 각각 호출한다. 예약 건은 DB의 현재 시각이 예약 시각에 도달하면 인수할 수 있다. 정기 관리 작업을 기다리지 않는다.
- 반환 건수는 요청 한도보다 작을 수 있다. 같은 유형·시각의 8건 이상 벌크는 그룹마다 상태를 한 묶음으로 저장할 수 있다. 묶음 전체의 수신증을 받은 순서대로 완료 처리하면 개별 행으로 풀지 않는다. 부분 인수·부분 완료·실패는 해당 그룹만 개별 상태로 전환한다. 동시 인수와 재시도 중에는 엄격한 순서를 보장하지 않는다.

## 완료 확인과 실패 보관

인수 트랜잭션이 확정된 후 외부 작업을 수행한다. 완료 확인(ACK)과 실패 보고에는 인수 시 받은 `receipt` 배열을 보낸다. 이 수신증은 해당 그룹과 현재 시도에만 유효하다. 아래의 `$1`은 각 SQL을 호출할 때 애플리케이션이 전달하는 배열이다.

```sql
SELECT aq.ack_events(42, 'sender', $1::uuid[]);
SELECT aq.fail_events(42, 'webhook', $1::uuid[], 'HTTP 503');
SELECT * FROM aq.consumer_dead_letters(42, 'webhook', 100);
```

실패 보관함(DLQ)은 그룹별로 조회한다. 운영자가 원인을 확인한 뒤 **이벤트 ID**로 다시 배정하거나 해당 그룹에서 폐기한다. 재배정은 시도 횟수를 초기화한다. 다른 그룹의 상태는 바뀌지 않는다.

```sql
SELECT aq.redrive_events(42, 'webhook', $1::uuid[]);
SELECT aq.discard_events(42, 'webhook', $1::uuid[]);
```

- 기본 완료 기한은 인수부터 15분이고 자동 재시도는 0회다. 명시적 실패나 기한 초과는 실패 보관함으로 간다. 재시도를 켜면 처음 지연 시간부터 두 배씩 늘려 최대 지연 시간까지만 기다린다. 최대 재시도 3회이면 최초 시도를 포함해 최대 4회 전달한다.
- 새 시도에는 새 수신증이 발급된다. 잘못된 그룹, 예전 수신증, 완료 기한을 넘긴 응답은 현재 시도를 완료할 수 없다. 같은 완료 요청은 정리 전까지 이미 승인된 건도 반환 건수에 포함한다. 정리 후 0건을 받더라도 외부 발송을 무조건 반복하지 않는다.
- 유효기간이 지나면 새 인수와 재배정이 차단된다. 기한 내 인수한 건은 완료 기한까지 응답할 수 있다. 한 번도 인수되지 않은 일반 구독은 만료 시 정리한다. 필수 구독이나 실패 후 재시도를 기다리던 건은 실패 보관함에 남긴다. 만료된 필수 로그는 원본을 따로 복구해 보관한 뒤 명시적으로 폐기한다.
- 외부 서비스가 요청을 수락한 직후 워커가 죽으면 DB에서 성공 여부를 알 수 없다. 자동 재시도나 운영자 재배정이 가능한 구독은 이벤트 ID와 구독처를 조합한 키로 수신 측에서도 같은 요청을 한 번만 반영하게 한다. 발송 결과가 불확실할 때는 제공사 기록부터 확인한다.

## 운영 중 변경

```sql
SELECT aq.pause_consumer_group(42, 'webhook');
SELECT aq.set_consumer_filters(42, 'webhook', ARRAY['message.delivered','message.failed']);
SELECT aq.set_consumer_rate(42, 'webhook', 250, interval '1 second');
SELECT aq.resume_consumer_group(42, 'webhook');
```

일시정지 중에도 새 이벤트는 배정되며 TTL과 이미 발급한 수신증의 기한은 계속 흐른다. 신규 배정만 멈추려면 빈 필터 배열 `ARRAY[]::text[]`을 설정한다. 구독별 한도를 풀려면 용량에 `NULL`을 전달한다. 같은 시간 구간에서 용량을 변경하면 이미 사용한 건수는 유지된다. 집계 주기를 바꾸면 한도를 초과하지 않도록 다음 구간까지 인수가 보류될 수 있다.

한도는 발행 시점이 아니라 **각 그룹의 인수 시점**에 차감한다. 같은 구독을 읽는 워커가 일반·예약 한도를 함께 사용한다. 한 원본을 세 그룹이 인수하면 연결된 고객사·채널·캠페인 한도도 세 건을 쓴다. 재시도도 한 건씩 차감한다. 문자 발송에만 적용할 한도는 `sender`에 지정한다.

## 정리와 권한

[자동 관리](cron.md)를 적용하면 1초 주기 작업이 완료 기한 초과와 만료를 처리한다. 모든 구독의 처리가 끝나거나 폐기되면 공유 본문을 비우고 중복 방지용 ID와 본문 해시를 보관한다. 해시는 내용의 일치 여부를 비교하는 작은 값이다. 해결되지 않은 실패 보관함이 하나라도 있으면 본문을 유지하므로 보관량을 확인한다.

공유 이벤트는 그룹마다 처리 완료 시점이 다르므로 시간별 파티션을 통째로 삭제하지 않는다. 매분 관리 작업이 마지막 본문 정리 후 `history_hours` 이상 지난 이력을 나누어 삭제한다. 기본은 24시간이며 0은 이력 삭제를 중지한다. 이력 삭제 후 같은 ID가 새로 등록될 수 있다. 이 구조에는 과거 이벤트를 모두 다시 읽는 기능이 없다. S3에서 복원할 때 발송 그룹에 재배정되지 않도록 구독 대상을 분리한다.

자동 관리 없이 사용할 경우 다음 SQL을 소유자 계정에서 실행한다. 두 번째 명령은 트랜잭션 블록 밖에서 실행한다.

```sql
SELECT aq.maintain_consumer_events(5000);
CALL aq.run_consumer_maintenance(24);
```

공개 실행 권한은 기본적으로 회수한다. 그룹 관리, 재배정·폐기와 정리 권한은 운영자로 제한한다. 아래 예시는 이미 만들어 둔 신뢰할 수 있는 서비스 계정에만 권한을 부여한다. 함수 실행 권한은 특정 큐나 그룹으로 자동 제한되지 않는다. 고객사에 이 계정을 공유하지 않는다.

```sql
GRANT USAGE ON SCHEMA aq TO queue_publisher, queue_worker;
GRANT EXECUTE ON FUNCTION
  aq.publish_event(bigint,uuid,text,bytea,timestamptz,interval),
  aq.publish_events(bigint,uuid[],text[],bytea[],timestamptz[],interval),
  aq.publish_events_mask(bigint,uuid[],text[],bytea[],timestamptz[],interval),
  aq.publish_encoded_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,bytea[]),
  aq.publish_frame(bigint,uuid[],text,bytea[],bytea,timestamptz,interval),
  aq.publish_frames(bigint,uuid[],text,bytea[],bytea[],timestamptz,interval)
  TO queue_publisher;
GRANT EXECUTE ON FUNCTION
  aq.consume_events(bigint,text,integer,boolean,text),
  aq.consume_events_wire(bigint,text,integer,boolean,text),
  aq.ack_events(bigint,text,uuid[]),
  aq.fail_events(bigint,text,uuid[],text)
  TO queue_worker;
```
