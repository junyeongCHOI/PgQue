# 큐 ID와 대형 그룹 운영 안내

0.10.0의 큐 ID(`lane_id`)는 부호 있는 64비트 정수다. 입력·인수·완료, 예약, 벌크, 이력, 그룹 관리에서 같은 타입을 쓴다. 범위는 −9,223,372,036,854,775,808부터 9,223,372,036,854,775,807까지다. 가능한 ID 개수와 실제 DB가 감당할 큐 수는 별개다.

## 한도는 인수 시점에 적용한다

컨슈머가 맡은 작업을 DB에서 가져갈 때 한도를 사용한다. 초당 1,000건이면 큐와 컨슈머 수에 관계없이 한 그룹 전체가 매초 최대 1,000건을 인수한다. 벌크 100건은 100건을 쓴다. 실패하거나 완료 확인이 늦어져도 이미 사용한 한도는 되돌리지 않는다. 트랜잭션을 취소하면 인수와 차감도 취소된다. DB 시계의 고정 구간으로 계산해 경계 직전과 직후에는 요청이 몰릴 수 있다. 외부 API 호출 속도를 직접 통제하려면 워커의 발송 시점도 제어해야 한다.

```sql
-- 신규 그룹 예시. 지정한 큐 ID가 사용 중이면 INSERT에서 중지한다.
SELECT aq.create_group('customer:orders', 10000, interval '1 second');
INSERT INTO aq.lane(lane_id,quota_keys)
  VALUES (9007199254740993, ARRAY['customer:orders']),
         (9007199254740994, ARRAY['customer:orders']);
SELECT aq.configure_group_scale('customer:orders',256);
SELECT aq.pause_group('customer:orders');
SELECT aq.set_group_rate('customer:orders',5000,interval '1 second');
SELECT aq.resume_group('customer:orders');
```

| 모드 | 장점 | 비용과 주의점 |
|---|---|---|
| 기본 직접 차감 | 설정이 간단하고 작은 한도를 나눠 쓰기 쉽다 | 동시 요청마다 그룹의 사용량 행을 잠근다 |
| 그룹당 공유 슬롯 16개 | 10만 큐에 16개만 유지하고 한도 행을 기다리는 횟수를 줄인다 | 미리 확보한 사용량 때문에 사용 통계가 실제 인수보다 앞설 수 있다. 다른 슬롯이 잠긴 동안 남은 한도를 당장 쓰지 못할 수 있다 |
| 큐별 `configure_scale` | 여러 한도 키를 동시에 쓰는 바쁜 큐에 적합하다 | 큐마다 16행을 쓰고 그룹 제어 때 회수할 데이터가 늘어난다 |

그룹 공유 슬롯은 `aq.s1_turn`, `aq.scale_turn`, `aq.scale_block_turn`에서 단일 한도 키를 쓰고 큐별 사전 배정이 없는 큐에 적용된다. 다른 경로도 같은 총한도를 지킨다. 여러 차원의 한도는 남은 허용량 중 가장 작은 값에 맞춘다. 공유 슬롯은 기본 꺼짐이다. `configure_group_scale`의 두 번째 인수는 한 번에 확보할 수량이다. 1~65,536을 받고 0으로 끈다. 남은 수량이 설정값의 16배보다 작으면 미리 더 확보하지 않는다.

사용량은 `aq.group_info.used`에 사전 확보분까지 포함한다. 그룹 정지·한도 변경 시 해당 구간의 미사용분을 회수한다. 설정은 전용 관리자 연결에서 호출마다 커밋한다. `pause_group`은 신규 인수를 막고 발행은 계속 받는다. 이미 발급한 작업은 취소되지 않는다. 발행까지 막는 STOPPED와 달리 일시정지 시 전체 큐의 발행 설정을 다시 쓰지 않는다. [그룹 상태별 동작](groups.md)을 참고한다.

[SDK](sdk/README.md)는 안전한 정수 범위 안의 기존 `number`를 지원한다. 큰 ID는 처음부터 `9007199254740993n` 또는 `BigInt("9007199254740993")`로 생성한다. JSON 경계에서는 문자열을 사용한다. 정밀도를 잃은 숫자를 뒤늦게 변환해도 원래 ID를 복원할 수 없다.

## 설치 및 0.9에서 전환

새 DB는 [자동 설치](cron.md) 또는 `install.sql`, 단건 전용이면 `install-s1.sql`을 사용한다. SQL 파일만 실행하면 정기 작업은 따로 등록한다. 일반·예약, 단건·벌크 API는 DB 안에서 SQL과 PostgreSQL 내장 절차 언어로 동작한다.

기존 DB는 **표준 aq 0.9 전용 오프라인 전환**이다. GitHub 원본 PgQue와는 별도 스키마다. 0.8 이하는 먼저 원래 0.9 배포본으로 올린다. 아래 명령은 설치 소유자가 쓰기 DB에 연결하는 예시다.

1. 백업 후 복제본에서 먼저 확인한다. 열 변경과 인덱스 재구축은 쓰기를 막고 추가 디스크와 변경 로그가 필요하다. 기존 재전달용 `aq.job`은 해시 분할 기준이 바뀌므로 임시 복사 후 다시 넣는다. 사용자 정의 객체, 정책, 별도 트리거와 권한 변경이 있는 DB는 따로 검토한다.
2. 발행·인수·완료·관리 호출을 멈추고 처리 중인 트랜잭션이 끝날 때까지 기다린다. pg_cron 사용 시 기존 보관 설정을 기록하고 아래 첫 명령으로 등록을 해제한다. 실행 중이던 정리 작업이 끝난 뒤 다음 단계로 진행한다.
3. 전환 스크립트는 한 트랜잭션으로 실행한다. 실패하면 원인을 해결하고 DB 버전을 확인한다. 이후 [소비 그룹 추가](consumer-groups.md)까지 완료한 뒤 연결 풀을 새로 만들고 SDK 0.13.0을 적용한다. 전환 후 구버전으로 복구하려면 백업이 필요하다.

```sh
psql -X -d 'service=queue_writer' -f cron-unregister.sql
psql -X -d 'service=queue_writer' -f upgrade-bigint.sql
psql -X -d 'service=queue_writer' -f upgrade-consumers.sql
# 아래 보관 시간은 예시다. 기존의 실제 보관 기간을 유지한다.
psql -X -d 'service=queue_writer' -v keep_hours=1 -v history_hours=24 -v history_batches=0 -f cron-register.sql
psql -X -d 'service=queue_writer' -f cron-status.sql
```

pg_cron을 사용하지 않는 DB에서는 두 전환 명령만 실행하고 원래 관리 절차를 재개한다. 관리 권한을 분리하는 경우 신설된 함수에는 필요한 실행 권한만 부여한다.

```sql
GRANT EXECUTE ON FUNCTION aq.configure_group_scale(text,integer) TO queue_admin;
```
