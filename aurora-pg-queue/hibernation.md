# 장기 정지와 점진적 복구

`aq.pause_group`을 커밋하면 인수가 즉시 중단된다. 기본 1시간이 지나면 관리 작업이 대기 행을 **활성 인덱스**에서 제외한다. 활성 인덱스는 워커가 다음 작업을 찾는 데 쓰는 검색 목록이다. 재개하면 새로 발행하는 작업과 이미 복구한 작업부터 처리할 수 있다. 별도 본문 보관소로 이동하거나 중복 방지 기록을 새로 만들지 않는다.

## 설치

[자동 등록](cron.md)을 사용하면 DB에서 장기 정지와 복구를 처리한다.

| 현재 환경 | 소유자가 쓰기 DB에서 실행할 파일 |
|---|---|
| 신규 DB, 일반·예약 큐의 단건과 벌크 | [install.sql](install.sql) |
| 신규 DB, S1 단건 전용 | [install-s1.sql](install-s1.sql) |
| 0.9.0 전체 또는 S1 설치 | [BIGINT 전환 안내](bigint.md) |

그 이전 버전은 0.9 배포본으로 먼저 전환한다. 별도 설정이 없으면 1시간 정지 뒤 그룹별로 큐를 256개씩 찾아 전환한다. 재개 명령이 끝나면 새 발행은 즉시 가능하다. 기존 정지 행은 복구가 끝난 순서대로 읽을 수 있다. 다른 정지 그룹의 제한은 유지된다.

## 그룹별 시간 설정

[그룹 설정 예제](groups.md)의 경로와 그룹이 있다고 가정한다. 1시간을 쓰는 그룹은 별도 설정을 하지 않아도 된다.

```sql
SELECT aq.set_group_hibernation('customer:A');                      -- 1시간으로 초기화
SELECT aq.set_group_hibernation('channel:push',interval '6 hours');
SELECT aq.set_group_hibernation('campaign:A:42',interval '15 minutes');
SELECT aq.set_group_hibernation('campaign:A:43',NULL);              -- 장기 전환 비활성화
SELECT aq.pause_group('campaign:A:42');

SELECT group_key,state,after_seconds,paused_at,due_at,phase,lanes,sleeping,pending
FROM aq.group_hibernation WHERE group_key='campaign:A:42';

SELECT aq.resume_group('campaign:A:42');
```

- 허용 범위는 0~2,147,483,647 정수 초다. `interval '0 seconds'`는 다음 관리 호출부터 전환한다. 월 단위와 소수 초는 거부한다.
- 기준은 DB가 정지 상태를 기록한 시각이다. 정지 중에 시간을 바꾸면 같은 시작 시각으로 다시 계산한다. 중복 정지 요청은 시간을 초기화하지 않는다. 재개 후 다시 정지하면 그때부터 새로 계산한다.
- 장기 전환은 `PAUSED`에 적용한다. `STOPPED`와 `CANCELLED`는 발행 및 인수를 차단하는 기존 의미를 유지한다. 비활성화는 물리적인 정지 표시를 해제할 뿐이다. 그룹이 여전히 `PAUSED`이면 워커의 인수는 계속 막힌다.
- 연결한 고객사·채널·캠페인 중 하나라도 장기 전환 조건을 충족하면 해당 경로를 장기 정지한다. 마지막 조건이 사라져야 복구한다. 다른 그룹이 단기 정지 상태라면 인덱스 복구가 끝나도 인수를 허용하지 않는다. 경로의 그룹 소속을 바꿀 때도 같은 규칙이 적용된다.
- `state`는 인수·발행 규칙이고 `phase`는 관리 진행 상태다. `HIBERNATING`은 전환 대기·진행, `HIBERNATED`는 전환 완료, `RESUMING`은 복구 진행을 뜻한다. `lanes`, `sleeping`, `pending`은 연결된 전체 경로 수, 장기 정지 완료 경로 수, 지금 관리가 필요한 경로 수다. 한 경로를 여러 그룹이 공유하면 다른 그룹의 정지 때문에도 `sleeping`이 0보다 클 수 있다.

## 자동 실행과 부하 조절

[자동 관리 설치](cron.md)는 매초 처리 대상이 있는지 확인한다. 장기 전환은 기본 한 시간 뒤부터 가능하다. 실제 전환·복구에는 다음 실행까지의 시간과 대기 행을 변경하는 시간이 걸린다. 수동 설치에서는 [전체](maintain.sql) 또는 [S1](maintain-s1.sql) 관리 호출에 전환과 복구가 포함된다. 전환 호출이 멈추면 이미 제외된 대기 행은 다음 관리 호출까지 복구되지 않는다.

```sql
-- 독립 실행. 이전 트랜잭션을 먼저 종료한 상태에서 호출한다.
CALL aq.run_group_maintenance(256,64,3);
```

첫 번째 값은 한 번에 바꾸는 최대 상태 행 수, 두 번째는 최대 반복 횟수, 세 번째는 커밋 후 다음 단계까지의 대기 시간(ms)이다. 한 호출에서 단계마다 다른 트랜잭션으로 커밋하고 대상이 없으면 조기에 종료한다. 경로에 대기 작업이 적으면 한 단계에서 최대 32번 경로를 선택해 남은 상태 행 처리량을 쓴다. 블록은 그 안에 메시지 1,000개가 있어도 상태 행 1개다. `SELECT * FROM aq.maintain_groups(256)`으로 한 번에 한 경로만 직접 처리할 수도 있다. 이때는 자동 커밋을 켠다. 다른 호출이 이미 처리하는 경로를 건너뛰므로 빈 결과가 항상 전체 완료를 뜻하지 않는다. 완료 여부는 위 조회로 확인한다.

자동 관리 시 별도 호출기를 시작할 필요가 없다. 실행 결과는 [cron-status.sql](cron-status.sql)에서 확인한다. 수동으로만 관리할 때는 [maintain-groups.sql](maintain-groups.sql)을 사용할 수 있다. 자주 호출하면 대기 시간은 줄지만 DB 자원 사용이 늘어난다.

## 워커와 데이터 안전성

- 유효기간(TTL), 예약 시각, 미확인 작업의 15분 기본 기한은 정지 중에도 흐른다. 정지 전에 워커가 받은 작업의 완료 확인(ACK)과 실패 기록은 계속 허용한다. 일부만 인수한 블록도 나머지 위치부터 이어서 처리한다.
- 전환을 시작할 때 경로의 발행 방식과 진행 중인 입력을 잠금으로 동기화한다. 이후 신규 발행은 일반·예약, 단건·벌크 모두 그 경로의 장기 정지 표시를 저장하므로 활성 인덱스에 들어가지 않는다.
- 관리 작업은 행을 잠글 수 없으면 해당 행을 건너뛰고 나중에 다시 찾는다. 한 단계가 끝나는 시점마다 정지·재개·정책 변경이 가능하다. 복구 중 다시 정지하면 새 시간 설정을 적용한다. 전체 순서를 엄격히 보장하지 않으므로 나중에 등록한 작업이 먼저 처리될 수 있다.
- 원본과 예약 본문 테이블을 복사하지 않는다. PostgreSQL은 상태를 바꾼 행의 새 버전을 기록한다. 상태 행 안에 본문을 저장하는 이전 API에서는 해당 행 안의 데이터도 다시 기록될 수 있다. 기존 인덱스의 오래된 항목은 PostgreSQL의 정리 작업(VACUUM)이 회수한다. 정지 직후 파일 크기가 줄어드는 것은 아니다.
- 이 기능은 활성 인덱스에 장기간 남는 대기 작업을 줄이는 용도다. 변경이 잦거나 정지 기간이 짧으면 인덱스 정리 비용이 절감 효과보다 클 수 있어 그룹별로 전환을 늦추거나 끌 수 있게 했다.

## 관리 권한

기존 그룹 관리 역할에 필요한 권한만 추가한다. 관리 작업은 DB 전체의 대상 경로를 처리하므로 일반 워커와 분리한다.

```sql
GRANT USAGE ON SCHEMA aq TO queue_admin;
GRANT SELECT ON aq.group_hibernation TO queue_admin;
GRANT EXECUTE ON FUNCTION aq.set_group_hibernation(text,interval),
  aq.maintain_groups(integer) TO queue_admin;
GRANT EXECUTE ON PROCEDURE aq.run_group_maintenance(integer,integer,integer) TO queue_admin;
```

[SDK 예제](sdk/README.md)
