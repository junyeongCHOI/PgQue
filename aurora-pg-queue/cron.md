# PostgreSQL 하나로 큐 관리하기

큐와 관리 로직은 PostgreSQL의 SQL 및 PL/pgSQL로 실행한다. PL/pgSQL은 DB 안에서 조건문과 반복문을 실행하는 PostgreSQL 내장 언어다. 정해진 시간에 이 SQL을 호출하는 역할은 **pg_cron**이 맡는다. 설치할 때만 PostgreSQL 명령줄 도구인 `psql`을 사용한다. 메시지 발행과 외부 API 호출 등 실제 업무는 기존 애플리케이션이 계속 담당한다.

동일한 Aurora 클러스터 안에서 기본 데이터베이스 `postgres`에 예약 목록을 저장하고 큐를 설치한 데이터베이스에서 SQL을 실행한다. 예를 들어 `postgres`와 `aq_test`는 하나의 서버 안에서 분리된 두 데이터베이스 이름이다. 별도 DB 서버, 관리 컨테이너, Redis 또는 상시 실행하는 관리 프로그램이 필요 없다.

## 자동 실행 항목

| 작업 이름 끝부분 | 시작 주기 | 역할 |
|---|---|---|
| `groups` | 1초 | 장기 정지 대상과 재개할 경로를 검색한다. 소비 그룹의 기한 초과, 유효기간 만료와 완료된 전달도 정리한다. 대상이 없으면 바로 끝낸다. |
| `maintenance` | 매분 | 시간별 파티션 준비, 만료 인덱스 정리, 미확인 본문 보존, 파티션 삭제, 개별 저장된 본문 정리, 단건 이력 압축 및 삭제, 이전 재전달 API의 만료 정리, 소비 그룹의 중복 방지 이력 삭제 |
| `logs` | 매시 17분 | 예약 목록에서 이 큐의 현재 소유자와 관리 작업 3개를 찾아, 종료 후 7일이 지난 실행 기록만 삭제 |

파티션은 큰 테이블을 시간대별로 나눈 저장 단위다. 삭제 시 미확인·실패 작업을 남기고, 여전히 사용할 예약이 있는 시간대는 건너뛴다. 한 주기에 종류별로 삭제 가능한 시간대를 하나씩 처리한다. 전체 설치에서 재전달을 지원하는 예전 API는 만료 시각 인덱스로 대상만 골라 작업·묶음 각각 2,000건씩 정리한다. 각 묶음 처리 뒤 3초가 지났는지 확인한다. 이 추가 인덱스는 만료 시각이 있는 예전 API에만 쓰기 비용이 든다. 처리 중 유효한 대여 기한은 보존한다.

- **예약 발송은 분 단위 정리를 기다리지 않는다.** 워커가 읽을 때 DB 시각과 예약 시각, 유효기간(TTL), 고객사·채널·캠페인 차원의 처리 한도를 확인한다. 완료 기한이 기본 15분을 넘기면 실패 보관함(DLQ) 조회에 나타난다. 자동 재전달은 하지 않는다. 재전달을 허용하는 이전 API에는 기존 정책이 적용된다.
- [소비 그룹](consumer-groups.md)은 그룹별로 자동 재시도를 켤 수 있다. 기존 1초 작업이 만료와 완료 처리를 나눠 실행한다. 기본 자동 재시도 횟수는 0이다. 별도 관리 컨테이너는 필요 없다.
- 장기 정지와 복구는 한 번에 최대 256개 상태 행을 바꾸고 변경을 확정한다. 한 호출에 최대 64번 반복하고 중간에 3ms씩 양보한다. 본문은 복사하지 않는다. 1초는 시작 주기다. 실제 전환 완료는 배경 작업 슬롯, 잠금과 대기량에 따라 더 걸린다.
- 정리 단계마다 별도 트랜잭션을 사용한다. 일반 잠금 대기는 250ms, 파티션 삭제에서 부모 테이블 잠금 대기는 15ms로 제한한다. 전체 수행 시간의 제한은 아니다. 실패한 호출의 이전 단계에서 확정한 결과는 보존된다. 같은 작업은 동시에 두 번 실행되지 않으며, 다음 주기에 남은 대상을 다시 찾는다. [pg_cron의 실행 방식](https://github.com/citusdata/pg_cron)
- [S1 단건 이력 보관](s1-history.md)의 기본값은 완료 후 최소 24시간이다. UUIDv7의 오래된 키는 이력을 삭제한 이후에도 재등록을 거절할 수 있다. 무작위 UUID는 이력이 없어지면 새로 등록될 수 있다. 이전 벌크의 중복 방지 키는 [저장량 관리 정책](storage.md)에 따라 새 DB에서 기본 24시간 이상 유지하고 기존 DB에서는 별도로 설정할 때까지 삭제하지 않는다. 관리 실행 로그의 7일과 큐 중복 방지 기간은 별개다.

## Aurora PostgreSQL Serverless v2

1. 쓰기 인스턴스에 적용되는 사용자 지정 파라미터 그룹에서 `shared_preload_libraries`의 기존 목록에 `pg_cron`을 추가한다. 기존 값은 보존한다. 확장 허용 목록을 쓰면 pg_cron도 허용한다. 설정을 적용하려면 재시작이 필요하므로 운영 중이라면 점검 시간에 적용하고 장애 조치 후보 인스턴스에도 같은 설정을 적용한다. [AWS 설정 절차](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/PostgreSQL_pg_cron.html)
2. 관리가 계속 실행돼야 하므로 최소 용량을 **0.5 ACU 이상**으로 설정한다. ACU는 Aurora의 컴퓨팅 용량 단위다. 유휴 시간에도 최소 용량 비용이 발생한다. 0 ACU로 자동 중지하면 pg_cron이 DB를 깨우지 못하며, 그 사이의 실행은 건너뛴다. 다시 켜지면 이후 주기에 남은 데이터부터 처리한다. [AWS 자동 중지 동작](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-serverless-v2-auto-pause.html)
3. 쓰기 엔드포인트의 `postgres` DB에서 관리자(`rds_superuser`)가 아래 설정을 확인한다. 이 구성에는 초 단위 예약을 지원하는 pg_cron 1.5 이상, 기본 메타데이터 DB `postgres`, 백그라운드 워커 실행이 필요하다. Aurora가 고정하는 `cron.use_background_workers`는 확인만 한다. 동시에 실행할 여유 슬롯을 세 개 확보하고 `max_worker_processes`는 `cron.max_running_jobs`보다 크게 유지한다. 시간당 로그 삭제를 확인하려면 `cron.log_run`이 켜져 있어야 한다.

```sql
SHOW shared_preload_libraries;
SHOW cron.database_name;
SHOW cron.use_background_workers;
SHOW cron.max_running_jobs;
SHOW max_worker_processes;
SHOW cron.log_run;
SELECT name,default_version,installed_version FROM pg_available_extensions WHERE name='pg_cron';
```

**권한 분리**를 위해 다음과 같이 설정한다. `queue_owner`는 실제 로그인 가능한 큐 설치 소유자로 바꾼다. 같은 관리자가 큐 스키마까지 소유하고 확장 설치 권한이 있는 경우에는 등록 스크립트가 확장도 설치한다. 일반 앱 계정에는 예약 권한이 필요 없다. 소유자 외의 계정에는 `aq` 스키마에서 객체를 생성하거나 수정할 권한을 주지 않는다.

```sql
-- postgres DB에서 관리자가 한 번 실행
CREATE EXTENSION IF NOT EXISTS pg_cron;
GRANT USAGE ON SCHEMA cron TO queue_owner;
GRANT EXECUTE ON FUNCTION cron.schedule_in_database(text,text,text,text,text,boolean),
    cron.alter_job(bigint,text,text,text,text,boolean) TO queue_owner;
-- 아래는 기존 기본 권한을 회수한 경우에만 필요하다. 행 단위 접근 정책은 유지한다.
GRANT SELECT ON cron.job TO queue_owner;
GRANT SELECT,DELETE ON cron.job_run_details TO queue_owner;
GRANT EXECUTE ON FUNCTION cron.unschedule(bigint) TO queue_owner;
```

큐 소유자가 큐 DB에서 스키마를 만들 수 있어야 한다. 같은 로그인으로 `postgres`에 연결하고 임시 테이블을 만들 수 있어야 한다. 다음 예시에서 `queue_writer`는 쓰기 엔드포인트와 **대상 큐 DB**를 지정하는 libpq 접속 프로필이다. 인증 정보는 두 DB 모두에 적용한다. 단일 세션에서 역할만 바꾸는 `SET ROLE`은 사용하지 않는다.

```sh
# 일반·예약의 단건과 벌크를 함께 사용하는 새 DB
psql -X -d 'service=queue_writer' -v keep_hours=1 -f install-cron.sql
```

단건만 사용하는 새 DB는 [install-s1-cron.sql](install-s1-cron.sql)로 파일명만 바꾼다. 설치 크기는 작지만 벌크·기존 재전달 API는 포함하지 않는다. 위 설치 파일은 빈 DB에서 한 번만 실행한다. 여러 모듈이 각각 변경 내용을 확정한다. 스키마 설치를 완료한 뒤 등록에서 문제가 발생했다면 원인을 해결하고 다음 등록 명령만 다시 실행한다.

## 기존 DB 전환과 설정 변경

**먼저 [0.10.0 전환 절차](bigint.md)를 완료한다.** 0.9에서 0.10으로 올릴 때는 큐의 쓰기와 정기 관리 작업을 중지하고 `upgrade-bigint.sql`로 스키마를 전환한다. 기존 0.8 이하 DB는 0.9 배포본의 파일로 0.9까지 올린다. 이전 버전과 이 버전의 모듈을 섞지 않는다. 0.10~0.12에서 0.13으로 올릴 때는 [전환 절차](storage.md)에 따라 [upgrade-consumers.sql](upgrade-consumers.sql)을 실행한다. 이미 등록된 정기 작업과 보관 설정은 그대로 유지된다. 아래 명령은 전환 후 자동 관리 등록 및 설정 변경용이다.

```sh
psql -X -d 'service=queue_writer' -v keep_hours=1 -v ahead_hours=6 \
  -v history_hours=24 -v history_batches=0 -f cron-register.sql
psql -X -d 'service=queue_writer' -f cron-status.sql
```

| psql 변수 | 로컬 최초 설치 환경 변수 | 의미 |
|---|---|---|
| `keep_hours` | `AQ_KEEP_HOURS` | 만료 시간대가 끝난 뒤 추가로 보관할 0~87,600시간. 새 설치 기본 1, 기존 DB는 명시 필수 |
| `ahead_hours` | `AQ_AHEAD_HOURS` | 현재 UTC 시간대 포함 1~168시간의 파티션을 준비한다. 기본 6 |
| `history_hours` | `AQ_HISTORY_HOURS` | 단건, 공유 이벤트와 정리가 활성화된 이전 API의 중복 방지 이력 보관 기간. 기본 24, 24~876,000. 0은 이력 삭제 중지 |
| `history_batches` | `AQ_HISTORY_BATCHES` | 기본 0은 처리 속도에 맞춰 자동 조절. 1~10,000은 회당 5,000행의 고정 반복 횟수 상한 |

재등록할 때 생략한 선택 인수에는 기본값이 다시 적용된다. 기존에 보관 기간을 길게 설정했거나 영구 보관 중이라면 **원래 값을 명시**한다. 보관 기간을 줄이면 다음 정리에서 데이터가 영구 삭제될 수 있다. 기본값은 이관에 걸린 시간과 실제 처리한 행 수로 다음 이관량을 조절한다. 자동 이력 정리의 상태는 `cron-status.sql`에서 확인할 수 있다. `budget_hit`이 연속으로 참이면 한 번에 주어진 시간 안에 처리를 마치지 못하고 있어 정리 지연과 DB 부하를 점검해야 한다.

작업 이름은 DB 고유 번호를 포함하는 `aq_<번호>_groups`, `aq_<번호>_maintenance`, `aq_<번호>_logs`다. 등록 시 같은 소유자의 기존 작업은 번호를 유지해 갱신하고 비활성 작업을 다시 켠다. 예약 설정 세 개는 한 트랜잭션에서 변경한다. 같은 이름을 이미 다른 용도로 사용하는 경우 덮어쓰지 않는다. 다른 소유자의 예약은 관리자에게 확인한다. DB 이름 변경·삭제·소유자 교체 전에는 기존 소유자로 먼저 해제하고, 복원 후에는 이전 예약을 점검한다.

```sh
# 자동 실행만 해제
psql -X -d 'service=queue_writer' -f cron-unregister.sql
```

해제는 큐, 관리 함수, 확장, 기존 로그를 유지한다. 실행 중 해제하면 해당 실행이 취소될 수 있다. 이전 단계에서 확정된 변경은 유지된다. 관리가 중지되면 장기 정지에서 복구할 행과 보관 정리 대상이 쌓일 수 있다. [상태 조회](cron-status.sql)는 세 작업의 활성 여부와 마지막 종료 결과를 표시한다. 첫 실행 전, 로그를 끈 경우, 조회 권한이 제한된 설정값에는 빈칸이 나올 수 있다.

## 로컬 Docker

배포본 루트에서 실행한다. 공식 PostgreSQL 17 이미지에 [pg_cron 패키지](docker/cron.Dockerfile)를 추가하고 [Compose](compose.yaml)의 유일한 기본 서비스인 `db`를 기동한다. 최초 빌드에는 패키지 다운로드가 필요하다. 설치 SQL은 이미지 안의 `/queue-src`에 복사된다. SQL을 바꾸면 다시 빌드한다. 새 모듈을 추가하면 `.dockerignore`의 허용 목록에도 등록한다. 새 데이터 볼륨에서는 [초기화 SQL](docker/init-queue.sql)이 전체 설치와 등록을 완료한다.

```sh
export AQ_LOCAL_PASSWORD="$(openssl rand -hex 24)"
export AQ_LOCAL_PORT=55441
docker compose up --build -d --wait db
docker compose exec -T db psql -X -U aq_dev -d aq_test -f /queue-src/cron-status.sql
```

암호는 기존 볼륨을 재사용할 때 필요하므로 안전하게 보관한다. 환경 변수 변경만으로 기존 DB의 암호나 예약 설정이 바뀌지 않는다. **기존 볼륨**은 [업그레이드 절차](storage.md)를 먼저 확인한다. 기존 볼륨에는 초기화 SQL이 자동 적용되지 않는다.
