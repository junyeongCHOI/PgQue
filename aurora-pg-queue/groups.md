# 고객사·채널·캠페인별 큐 제어

0.10.0의 [공유 슬롯과 BIGINT 설정](bigint.md)과 [장기 정지 전환](hibernation.md)을 확인한다.

그룹은 여러 큐 경로(`lane`)가 공유하는 처리 한도와 실행 상태다. 고객사 A의 푸시 캠페인 42를 경로 101에 연결하면 일반·예약, 단건·벌크가 모두 같은 정책을 쓴다. 예를 들어 고객사에 100건, 채널에 20건, 캠페인에 3건이 남아 있다면 워커가 한 번에 최대 3건을 인수한다. 세 그룹에서 각각 3건을 차감한다.

그룹은 **경로 단위**로 연결한다. 업무마다 고객사·채널·캠페인 조합이 다르면 별도 경로 번호를 할당한다. 페이로드(메시지 본문)를 읽어 고객사를 추론하지 않는다. 한 경로의 소속을 바꾸면 그 경로에서 이미 대기 중인 예약과 일반 메시지에도 새 정책이 적용된다. 다른 고객사의 대기 작업이 남은 경로를 재사용하지 않는다. 그룹은 권한 분리나 전역 순서 보장 기능이 아니다.

## 설치와 업그레이드

| 환경 | 쓰기 DB에서 소유자가 실행할 파일 |
|---|---|
| 새 DB에서 일반·예약 단건과 벌크 모두 사용 | [install.sql](install.sql) |
| 새 DB에서 S1 단건만 사용 | [install-s1.sql](install-s1.sql) |
| 기존 0.9 DB | [BIGINT 전환 절차](bigint.md) |

소유자 계정으로 새 전용 DB에 전체 스키마를 설치하는 예시다.

```sh
psql -X -v ON_ERROR_STOP=1 -d 'service=queue_writer' -f install.sql
```

## SQL 사용 예

```sql
-- 고객사 A의 서로 다른 두 캠페인이 고객사 한도와 푸시 한도를 공유한다.
BEGIN;
INSERT INTO aq.lane(lane_id) VALUES (101),(102);
SELECT aq.create_group('customer:A',100000,'60 seconds');
SELECT aq.create_group('channel:push',10000,'1 second');
SELECT aq.create_group('campaign:A:42',500,'1 second');
SELECT aq.create_group('campaign:A:43');
SELECT aq.set_lane_groups(101,ARRAY['customer:A','channel:push','campaign:A:42']);
SELECT aq.set_lane_groups(102,ARRAY['customer:A','channel:push','campaign:A:43']);
SELECT aq.configure_scale(101,32);
SELECT aq.configure_scale(102,32);
COMMIT;

-- 101만 인수 중지. 발행은 계속된다.
SELECT aq.pause_group('campaign:A:42');
SELECT aq.set_group_rate('campaign:A:42',800,'1 second');
SELECT aq.resume_group('campaign:A:42');

-- 101, 102와 같은 채널을 쓰는 다른 고객의 경로에도 적용된다.
SELECT aq.pause_group('channel:push');
SELECT aq.resume_group('channel:push');

SELECT * FROM aq.group_members WHERE lane_id=101;
SELECT * FROM aq.group_info WHERE group_key='customer:A';
```

- 그룹 키는 `customer:`, `channel:`, `campaign:` 뒤에 구분자를 포함할 수 있는 ID를 붙인다. 전체 길이는 UTF-8로 최대 256바이트다. 같은 키는 모든 경로에서 공유한다. 고객사마다 같은 캠페인 번호를 쓴다면 `campaign:A:42`처럼 고객사도 넣는다.
- 같은 키와 정책으로 `create_group`을 재실행해도 상태나 사용량이 초기화되지 않는다. 같은 이름의 기존 할당량 키를 그룹으로 전환할 때는 원래 한도와 시간 구간을 그대로 지정한다. 이미 해당 키를 쓰는 모든 경로가 이 그룹에 속한다. 이후 한도 변경은 `set_group_rate`로 한다.
- `aq.attach_group(101,'channel:push')`는 하나를 추가하고 `aq.detach_group(101,'channel:push')`는 하나만 해제한다. `set_lane_groups`는 지정한 그룹 목록으로 한 번에 교체한다. 빈 배열 `ARRAY[]::text[]`는 모든 그룹 연결을 해제한다. 등록하지 않은 키나 중복 키는 거부한다. 일반 속도 제한 키는 유지된다.
- 그룹 관리 함수는 각각 짧은 `READ COMMITTED` 트랜잭션에서 호출한다. 이 격리 수준에서는 이후 SQL 문장이 다른 연결에서 커밋한 변경을 볼 수 있다. 운영 중에는 관리 호출과 워커의 처리를 다른 트랜잭션으로 나눈다. 관리 호출은 서로 순서대로 실행되며 같은 DB의 발행과 인수는 이 관리 전용 잠금을 사용하지 않는다.

## 상태와 현재 작업

`aq.set_group_state('campaign:A:42','DRAINING')`처럼 지정한다. 발행과 인수는 연결된 **모든 그룹**이 각각 허용해야 한다. 고객사를 중지한 채 캠페인만 재개해도 새 인수는 계속 차단된다.

| 상태 | 새 발행 | 새 인수 | 용도 |
|---|---|---|---|
| ACTIVE | 허용 | 한도 내 허용 | `resume_group`이 설정하는 정상 상태 |
| PAUSED | 허용 | 차단 | `pause_group`으로 일시정지하고 대기열 유지 |
| DRAINING | 차단 | 한도 내 허용 | 기존 작업만 처리하고 비우기 |
| STOPPED | 차단 | 차단 | 발행과 인수를 모두 일시 중단 |
| CANCELLED | 차단 | 차단 | 그룹 자체를 재개할 수 없는 종료 상태 |

발행 차단 시 오류 코드 `55000`을 반환한다. 새 인수를 차단하면 워커는 빈 결과를 받는다. 이전 작업의 완료 확인(ACK)과 다음 인수를 같이 요청한 경우에도 이전 ACK는 적용된다. 정지 명령은 이미 진행 중인 관련 인수 트랜잭션을 기다린다. **정지 커밋 전에 워커가 인수한 작업은 계속 실행될 수 있다.** 외부 API 호출이나 워커 메모리 속 작업을 DB가 취소하지 않는다.

정지 중에도 예약 시각, 메시지 유효기간(TTL), 이미 인수한 작업의 ACK 기한은 계속 흐른다. 재개 후 도래한 예약은 유효기간 안에서만 인수할 수 있다. S1과 최대 한 번 인수 API에서 미확인 작업은 기본 15분 후 실패 보관함(DLQ)에 표시한다. 정지나 취소만으로 작업을 삭제하거나 DLQ로 보내지 않는다. CANCELLED 그룹도 관리자가 경로에서 분리하면 해당 경로의 기존 작업에 더는 적용되지 않는다.

## 한도 회계와 성능

- 한도의 단위는 **인수한 메시지 수**다. 등록 속도, 외부 API 호출 시각, 워커 수를 제한하지 않는다. DB 시계 기준의 고정 구간을 사용한다. 초 경계 직전과 직후에 각각 한도만큼 인수할 수 있다. 구간 길이는 1~2,147,483,647 정수 초다. 용량은 양의 정수이며 `NULL`이면 속도 상한이 없다.
- 같은 구간에서 한도를 낮출 때 이미 인수한 양을 보존한다. 100건 중 80건을 인수한 뒤 한도를 50으로 줄이고 다시 90으로 올리면 10건만 더 허용한다. 사용 기록이 있는 그룹에서 **구간 길이**를 바꾸면 중복 허용을 막기 위해 새 구간 경계까지 기다릴 수 있다. 대기 중 다시 변경해도 기존 대기 기한이 앞당겨지지 않는다. `group_info.hold_until`로 확인한다.
- `aq.configure_scale`은 경로를 16개 처리 구역으로 나누고 각 구역에 허용량을 미리 배정해 공유 카운터의 잠금 횟수를 줄인다. `group_info.used`에는 아직 쓰지 않은 배정량이 포함될 수 있다. 그룹 변경 시 영향을 받는 경로의 유효한 잔여량을 각 한도에 돌려주고, 이를 공유하는 다른 경로의 이전 대기 시각도 해제한다. 이미 유효기간이 끝난 배정량은 보수적으로 반환하지 않는다. 한도가 작고 경로가 많으면 배정량을 1로 설정해 남는 허용량을 줄일 수 있으나 카운터 잠금 횟수가 늘어난다.
- 변경 비용은 연결된 경로·처리 구역과 잔여량을 공유하는 경로 수에 따라 달라진다. 대기 중인 메시지 본문이나 예약 데이터를 다시 쓰지 않는다. 발행과 인수 때마다 SDK가 정책을 따로 조회하지 않는다. 일반 벌크는 발행 허용과 TTL 저장 위치를 한 번에 확인한다. S1은 발행 시 기존 외래 키 잠금과 본문 저장 시점의 검사로 동시 변경을 처리한다.
- S1은 일반과 예약 메시지에 같은 중복 방지 이력을 사용한다. 개별 UUID 벌크와 고정 블록은 [기존 식별자 규칙](once.md)을 유지한다. 같은 업무를 S1과 벌크 등 서로 다른 중복 방지 저장소에 재전송하면 중복 실행될 수 있다. 확인된 인수 뒤 워커 장애로 실행이 누락될 수도 있다. 외부 시스템에서의 정확히 한 번 실행까지 보장하지 않는다.

## 관리 권한

아래 예시는 이미 존재하는 전용 관리 역할을 사용한다. 발행자와 워커에게는 사용하는 데이터 처리 함수의 실행 권한만 부여한다. 그룹 관리자에게는 다른 고객사의 경로까지 변경할 수 있는 권한이 생기므로 애플리케이션에서 고객별 접근을 제한한다.

```sql
GRANT USAGE ON SCHEMA aq TO queue_admin;
GRANT SELECT ON aq.group_info,aq.group_members TO queue_admin;
GRANT EXECUTE ON FUNCTION aq.create_group(text,bigint,interval),
  aq.set_group_rate(text,bigint,interval),aq.set_group_state(text,text),
  aq.pause_group(text),aq.resume_group(text),
  aq.attach_group(bigint,text),aq.detach_group(bigint,text),
  aq.set_lane_groups(bigint,text[]) TO queue_admin;
```

## 확인 방법

- [SDK 예제](sdk/README.md)에서 TypeScript 그룹 메서드를 확인할 수 있다. SDK와 SQL을 함께 업그레이드한다.
