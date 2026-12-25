# 08. 정직한 한계선 (Honest Limits)

> "가볍다"는 주장은 측정으로 증명하고, "안 된다"는 것은 숨기지 않고 문서화한다
> ([07-cost-efficiency.md](07-cost-efficiency.md) 비용 철학 4와 동일 원칙, Ballista
> 문제 2의 P0 몫). 이 문서는 Arsenal이 **지금 무엇을 보장하고, 무엇을 보장하지
> 않는지**를 한 곳에 모은다.

## 단일 노드 처리 envelope

Arsenal(Pugio/Gladius)은 분산 엔진을 만들지 않는다([설계 원칙 1](roadmap.md)) —
빌린 엔진(DuckDB) 위에서 단일 노드 벡터화가 커버하는 구간을 겨냥한다. 아래
수치는 [`benchmarks/RESULTS.md`](../benchmarks/RESULTS.md)의 실측 1회 실행 결과다.

| 항목 | 값 |
|---|---|
| 입력 규모 | ~1.01 GB (13,000,000 rows, Parquet) |
| 변환 | `filter` + `cast` + `select` (scenario-D 스타일) |
| 중앙값 소요 시간 | 0.105s (3회 실행) |
| 처리량 | ~123.9M rows/sec |
| 측정 머신 | Apple M3 Pro (12 cores), 36GB RAM, macOS, 로컬 NVMe |

**이 숫자를 어떻게 읽어야 하는가:**

- **같은 머신 회귀 기준선이지, 크로스 머신 보증이 아니다.** "이 규모 → 이 시간"은
  이 저장소의 CI/개발 머신에서 "이 변경이 N배 느려졌는가"를 판단하기 위한
  것이지, 사용자 환경에서의 성능 SLA가 아니다.
- **웜 캐시 측정이다.** 입력 Parquet을 타이밍 직전 같은 프로세스에서 생성했기
  때문에 OS 페이지 캐시에 이미 올라가 있을 가능성이 높다 — 콜드 디스크 I/O를
  측정한 것이 아니다.
- **컬럼 프로젝션 pushdown이 적용된다.** DuckDB의 Parquet 리더가 실제로 쓰이는
  컬럼만 읽고(5개 중 4개), `filter`가 행의 절반 가까이를 먼저 쳐낸다 — 전체
  1GB가 메모리에 그대로 올라간 적 없는 실행이다.
- 12 코어 병렬 실행(`PRAGMA threads`) 결과다.
- **재실행할 때마다 갱신할 숫자다.** `gladius.engine.run_transform`이나
  트랜스파일러가 바뀌면 `benchmarks/bench_transform.py`를 다시 돌리고
  `RESULTS.md`를 갱신한다 — 오래된 벤치마크는 신뢰할 수 없는 벤치마크다.

## 지원하지 않는 것 (의도된 범위 밖)

아래는 버그가 아니라 **설계 선택**이다. 언제 다시 볼지는 [roadmap.md](roadmap.md) ·
[01-scope.md](01-scope.md)의 P1/P2 표에 이미 정해져 있다.

| 항목 | 우선순위 | 왜 지금은 아닌가 |
|---|---|---|
| 밀리초급 실시간 스트리밍 | 범위 밖 | Hasta(0.4)는 폴링 마이크로배치(초~분)다. Kafka 토픽도 같은 마이크로배치로 읽지만, binlog/WAL 등 DB 로그 기반 CDC, Flink식 상태 연산·윈도 조인, exactly-once 외부 전송은 하지 않는다 — 아래 [Hasta 절](#hasta-스트리밍의-보장과-한계-04) 참고. 밀리초급은 전용 인프라 없이는 불가하다([07-cost-efficiency.md](07-cost-efficiency.md) "줄여주지 못하는 비용"). |
| 범용 분산 실행 | 범위 밖 | Ballista(0.4)는 portable Gladius 플랜 하나를 Spark on Kubernetes에서 실행하고 Iceberg로만 커밋한다. raw Parquet 원격 출력의 원자성, 임의 Spark 코드·raw SQL·Python UDF의 분산 실행, 클러스터 프로비저닝은 하지 않으며 그 인프라 비용은 사용자가 진다 — 아래 [Ballista 절](#ballista-분산-실행의-보장과-한계-04) 참고. |
| 스키마 드리프트 감지+정책 | P1 | `schema_drift`로 `allow`/`warn`/`block`을 선택한다. `warn`은 경고 후 최신 스냅샷을 기록하고, `block`은 해당 unit을 failed 처리해 적재를 막는다. 이전 실행과의 비교는 그 실행의 첫 non-empty batch로 한다(필드명·타입·nullable). 파일 소스는 0.6.14부터 같은 실행 안의 모든 파일을 첫 파일과 비교해, 뒤쪽 파일의 컬럼 추가·삭제(이름 변경 포함)도 정책대로 처리한다. 타입 차이는 파일 간 타입 검사가 따로 맡는다. |
| 증분 변환 (`incremental: by_unit/by_key`) | P1 | 입력 파일 시그니처와 변환 스펙 해시를 SQLite에 기록한다. 신규 파일은 `by_unit`에서 append하고 `by_key`에서는 신규 결과가 기존 키를 덮어쓴다. 기존 파일 변경·삭제 또는 스펙 변경은 안전성을 위해 전체 재계산한다. `by_key`는 소스에서 삭제된 행을 추론하지 않는다. |
| Python UDF step | P1 | `steps`의 `python`, `args`, `output`으로 `module:function`을 등록하고 SQL 호출로 컴파일한다. 실행 환경에는 `de-gladius[python]`(numpy)가 필요하며, 함수의 부작용·분산 실행·벡터화는 보장하지 않는다. |
| `pugio status --cost` | P1 | 완료된 unit의 누적 행 수·바이트·처리 시간과 마지막 완료 시각을 보여준다. `--max-age-seconds`를 함께 주면 freshness 상태와 stale alert를 출력한다. 단가 환산·외부 알림 전송·분산 집계는 P2 범위다. |
| lineage | P1 | Pugio run 시작 시 source type/ref와 sink type/ref를 상태 DB에 최신 edge로 기록한다. column-level lineage·알림·다중 파이프라인 graph 조회는 아직 없다. |
| Onager small-file compaction/backfill | P1 | `onager compact`가 로컬 Parquet 디렉터리의 target 크기 미만 파일을 자동 선정하고 `--dry-run`, `--max-input-bytes`, JSONL 실행 로그를 제공한다. Scutum file lock의 bounded retry/backoff와 성공 전 원본 backup을 사용하며, `run_backfill`은 snapshot workspace에서 실행되고 explicit `promote_backfill` 전에는 활성 dataset을 바꾸지 않는다. S3/GCS URI는 지원하지 않는다. |
| Spatha workflow | P1 | `Workflow`가 중복·미존재 dependency와 cycle을 검증하고, 준비 신호·실행 window·priority를 반영한 `ready_tasks`/`run_ready`와 task lock retry를 제공한다. 외부 신호 감시 데몬은 없다. |
| Scutum data contract | P1 | `PipelineSpec.contract`가 `DataContract.check(RecordBatch)`와 연결되어 필드 존재·Arrow 타입·실제 null 값·추가 필드를 검사하고 block/quarantine/warn 정책을 적용한다. `FileLock`은 lock 충돌 retry/backoff를 제공한다. |
| dlt/dbt 인터롭 | P1 | `type: dlt` 래퍼와 `arsenal.yaml`의 `- dbt: ./project` 단계가 optional extra로 제공된다. dlt는 소스 함수·리소스의 인증/페이지네이션을 사용하고, dbt 단계는 `dbt run`만 호출한다(`deps`/`test`/`build` orchestration은 아직 없음). |
| S3/GCS sink | P1 | `sink.type: parquet`의 `s3://`, `gcs://`, `gs://` 경로를 DuckDB `httpfs`로 쓸 수 있다. unit ID 기반 결정적 객체 키로 멱등성을 보장하지만, 원격 객체 교체의 cross-provider 원자성은 보장하지 않는다. |

## 파일·페이지 수집에서 알아 둘 것

- **CSV 타입은 파일마다 따로 추론한다.** 앞자리 0이 있는 정수 모양 컬럼은 문자열로 남기고
  (정수 컬럼만 한 번 더 읽어 확인하므로 그만큼 파싱 비용이 든다), 한 실행 안에서 파일끼리 타입이
  다르면 경고한다. 추론에 맡기지 않으려면 `source.column_types`로 고정한다. JSONL·Excel에는
  타입 고정이 없다.
- **Excel은 `.xlsx`·`.xlsm`·`.xlsb`·`.xls`를 자동 판별한다.** 첫 시트만 읽는다.
- **`offset`·`page` 모드의 기본 종료 조건은 "`size`보다 짧은 페이지"다.** 서버가 페이지 크기를
  `size`보다 작게 제한하면 첫 페이지에서 끝나고 성공으로 보고된다. Pugio는 서버의 상한을 알 수
  없으므로 이 경우를 감지하지 못한다. `pagination.stop_on: empty_page`가 상한과 무관한 방법이다.
- **스키마 드리프트 비교는 실행의 첫 non-empty batch만 이전 실행과 비교한다.** REST 소스의
  페이지 간 타입 차이는 보고하지 않는다.

## 파일 데이터셋 게시(`arsenal dataset`)에서 알아 둘 것

- **매번 전체 스냅샷을 비교한다.** 원본에서 삭제된 행은 `removed`로 보이고 `apply`하면 게시
  결과에서도 사라진다. 변경분만 받는 증분 방식이 아니므로, 큰 테이블은 실행마다 전체를 읽는다.
- **JSONL은 파일마다 타입을 추론한다.** 어떤 컬럼이 한 스냅샷에서 전부 NULL이면 0.6.8부터는
  게시된 타입을 그대로 쓰고 값 변경(`updated`)으로 보고한다. 0.6.7은 이 경우를 스키마 변경으로
  거부했다. 양쪽에 값이 있는데 타입이 다르면 지금도 거부한다.
- **Excel은 첫 시트를 모든 열 문자열로 읽는다.** CSV와 같은 규칙이라 사번의 앞자리 0이 남고 정수는
  `1234`처럼 보이는 그대로 비교된다. 날짜는 `2026-01-25 00:00:00` 형태의 문자열이 된다. 다른
  시트는 읽지 않는다. Excel이 열린 통합 문서 옆에 만드는 `~$` 잠금 파일은 입력에서 뺀다.
  `excel` 추가 기능(fastexcel)이 필요하다.
- **Postgres 게시(`--postgres-table`)는 스냅샷 전체를 매번 다시 쓴다.** 한 트랜잭션 안에서 대상
  테이블의 행을 지우고(DELETE) 새 스냅샷을 넣는다. 테이블을 지우고 다시 만들지 않으므로 그 위의
  뷰·권한·주석이 남고, 읽는 쪽은 커밋 전까지 이전 스냅샷을 본다. 지운 행은 autovacuum이 정리할
  때까지 공간을 차지한다. 순서는 Postgres 커밋이 먼저이고 DuckDB 커밋이 뒤다. Postgres가
  실패하면 둘 다 이전 상태로 남는다. 반대로 Postgres 커밋 직후 DuckDB 커밋이 실패하면 Postgres만
  한 번 앞서 있고, 다음 `apply`가 다시 맞춘다. 스키마는 만들지 않는다. 이미 있는 테이블의 열
  이름·순서·타입이 스냅샷과 다르면(예: DBA가 `varchar(50)`으로 만든 경우) 거부한다.
- **거부되거나 실패한 `apply`는 `dataset status`를 `failed`로 남긴다.** 의도된 동작이다. 게시
  결과는 마지막 성공 상태 그대로지만 새 입력은 게시되지 않았으므로, 다음 성공한 `apply` 전까지
  상태 검사는 exit 1이다(거부된 `apply` 자체는 exit 2). `--expect` 토큰이 오래돼 거부된 경우도 같다. `preview`를 다시 보고
  `apply`하면 풀린다.
- 운영 Cloudflare D1 테이블로 확인한 기록은
  [examples/real-world/d1-snapshot](../examples/real-world/d1-snapshot/README.md)에 있다.

## sink별 멱등 보장 범위

Scutum 설계 원칙("끝점 능력별 멱등 전략을 명시", [roadmap.md](roadmap.md) Scutum
문제 3)의 실제 구현 상태다.

| sink | 멱등 단위 | 전략 | 구현 |
|---|---|---|---|
| **parquet** | 파일 단위 | 결정적 파일명(`{unit_id}.parquet`) + `os.replace`로 원자 교체. 같은 unit은 같은 파일 → 재실행 = 덮어쓰기 = 중복 없음. | [`sinks/parquet.py`](../packages/pugio/src/pugio/sinks/parquet.py) |
| **duckdb** | 키 단위 upsert | `merge_key`로 식별되는 기존 행을 지우고 batch를 한 트랜잭션 안에서 delete+insert. in-batch 중복 `merge_key`는 `__arsenal_seq` 합성 컬럼 + `QUALIFY row_number() ... = 1`로 batch 내 마지막 값만 남긴다(postgres의 `ON CONFLICT` last-wins와 동일 결과를 내기 위함). | [`sinks/duckdb.py`](../packages/pugio/src/pugio/sinks/duckdb.py) |
| **postgres** | 키 단위 upsert | `merge_key`를 `PRIMARY KEY`로 둔 테이블에 `INSERT ... ON CONFLICT (merge_key) DO UPDATE SET ...`. 컬럼 전체가 merge_key면 `DO NOTHING`. | [`sinks/postgres.py`](../packages/pugio/src/pugio/sinks/postgres.py) |

### 알려진 한계 (Known Limitations)

- **postgres sink는 optional extra(`psycopg`)가 필요하다.** `de-arsenal`/`pugio`
  기본 설치(`uv tool install de-arsenal` / `pip install pugio`)에는 psycopg가
  포함되지 않는다 — `postgres` extra를 명시적으로 설치해야 한다
  (`uv tool install "de-arsenal[postgres]"` 또는 `pip install "pugio[postgres]"`).
  extra 없이 `build_sink`에 `sink: postgres` spec을 넘기면 `pugio.sinks`가
  `ModuleNotFoundError`를 잡아 `FatalError`("postgres sink requires the
  'postgres' extra: pip install pugio[postgres]")로 번역한다 — `api-to-postgres`
  레시피를 extra 없이 그대로 `arsenal run`하면 원문 traceback이 아니라 이 명확한
  에러 메시지로 즉시 중단된다.
- **`pugio dlq retry`는 REST `cursor`/`link` 페이지네이션을 지원하지 않는다
  (P0 스코프 락).** 프론티어 커서는 앞으로만 전진하므로, 격리된 과거 페이지의
  `unit_key`(`cursor=<val>`)는 재실행이 다시 생성할 수 없다 — requeue해도
  다음 run이 그 unit을 절대 재등록하지 않아 영원히 고아가 된다. `dlq retry`는
  이 조합을 명시적으로 거부하고 evidence(DLQ 파일)를 보존한다
  (`packages/pugio/src/pugio/cli.py`의 `dlq_retry`). `offset`/`page`/`file`/
  `database`/`python` 소스는 `unit_key`가 결정적으로 재생산되므로 정상 재시도된다.
- **DuckDB scanner 경로(postgres/mysql `DatabaseSource`)의 오류 분류는 서버 원문에
  기댄다.** DuckDB는 ATTACH 단계의 인증 실패도 `IOException`으로 올리므로,
  `_raise_classified_duckdb`가 메시지로 다시 가린다. 잘못된 비밀번호, `pg_hba.conf`
  거부, 없는 database·role(postgres)과 `Access denied`, `Unknown database`(mysql)는
  `FatalError`로 즉시 멈추고, 연결 거부·타임아웃 같은 나머지 IO 오류만 재시도한다.
  서버 메시지가 다른 언어로 나오도록 설정된 경우(`lc_messages`)에는 인증 실패가 다시
  재시도로 분류될 수 있다. 그때도 백오프가 소진될 때까지 재시도할 뿐 결과가 틀리게
  나오지는 않는다.

## Hasta 스트리밍의 보장과 한계 (0.4)

| 항목 | 보장하는 것 | 보장하지 않는 것 |
|---|---|---|
| 전달 | batch를 sink에 먼저 쓰고 lease로 fence된 체크포인트를 그다음에 전진시킨다. 어느 시점에 죽어도 커밋 안 된 batch 하나만 **같은 identity**로 재생되고 sink가 멱등하게 쓴다 — 12번 죽는 러너로 10만 이벤트가 정확히 한 번 도착(`packages/hasta/tests/test_resume_100k.py`) | 소스가 같은 cursor에 다른 이벤트를 돌려주는 경우. 이벤트 id·cursor가 안정적이어야 한다 |
| CDC | Postgres outbox의 `I`/`U`/`D` envelope를 `sequence` 순으로 DuckDB/Postgres에 트랜잭션으로 적용, event-id ledger로 재생 안전 | binlog/WAL 등 DB 로그 기반 CDC. Kafka 소스는 메시지를 행으로 적재할 뿐 `I`/`U`/`D` 적용을 하지 않는다. table cursor 선언은 hard delete를 볼 수 없어 CDC로 취급하지 않는다 |
| Kafka | offset은 브로커의 consumer group이 아니라 Hasta 체크포인트에 있고, batch를 쓴 뒤에만 전진한다. poll 시작 시점의 high watermark까지만 읽어 batch가 유한하다. 쓰고 커밋하기 전에 죽으면 ledger에 기록된 offset 범위를 **그대로** 다시 읽어 같은 identity로 재생한다 — 실제 Redpanda에서 생산이 계속되는 중에 8번 죽여도 2만 건이 정확히 한 번 도착(`packages/hasta/tests/test_kafka_redpanda.py`) | retention·compaction으로 지워진 offset(그때는 범위를 밝히며 실패한다), 토픽 여러 개, Avro/Protobuf·스키마 레지스트리, 여러 러너가 파티션을 나눠 읽는 consumer group 방식 |
| 깨진 메시지 (Kafka) | 기본값(`on_bad_message: fail`)은 그 offset에서 멈춘다. `quarantine`이면 JSON 객체가 아니거나 계약의 타입·null 조건을 혼자 어기는 메시지, 이벤트 시각을 읽을 수 없는 메시지를 이유와 함께 DLQ에 남기고 나머지를 적재한 뒤 계속한다. offset은 batch identity에 그대로 들어가 재생해도 같은 메시지가 격리된다 | 격리한 메시지의 자동 재투입. 계약에 없는 컬럼의 타입이 한 batch 안에서 섞인 경우(컬럼 이름을 밝히며 멈춘다). `validate` 규칙과 `allow_extra: false` 위반은 여전히 batch 단위다 |
| 밀린 양 (Kafka) | `hasta status`가 브로커에 물어 파티션별 남은 offset 수와 가장 오래 기다린 메시지의 나이를 보여 주고, 그 나이가 `--max-lag-seconds`를 넘으면 `lagging`이다. retention이 먼저 지운 offset은 `records_lost`로 알린다 | 정확한 건수: 트랜잭션 표시와 compaction으로 빠진 offset도 센다. 나이는 메시지 timestamp 기준이라 생산자가 과거 시각을 넣으면 크게 나온다. 브로커가 답하지 않으면 양을 알 수 없고 마지막 커밋 시각으로만 판단한다(`--fail-on-alert`는 이때 exit 2) |
| Iceberg sink | batch 하나가 batch id로 태그된 Iceberg 스냅샷 하나다. 커밋 뒤·체크포인트 전에 죽어 같은 id로 재생되면 스냅샷 이력에서 id를 보고 다시 append하지 않는다(`merge_key`가 있으면 upsert). 카탈로그 속성(토큰·엔드포인트)은 revision에 들어가지 않는다 — Redpanda에서 죽는 러너로 5천 건이 한 번씩, batch당 스냅샷 하나(`packages/hasta/tests/test_kafka_redpanda.py`) | 스냅샷 만료 뒤의 재생: batch id 기록이 스냅샷 이력에만 있다. outbox CDC의 `D` 적용(DuckDB/Postgres만) |
| 동시성 | 스트림당 러너 하나(SQLite lease). Onager compaction은 lease를 잡고서만 실행되고 반쯤 커밋된 batch가 있으면 거부한다 | 여러 호스트에 걸친 lease, 데몬 감독·자동 재시작 |
| 종료·재처리 | `SIGINT`/`SIGTERM`은 진행 중 batch를 커밋하고 멈춘다. `checkpoint reset --confirm`은 새 generation으로 재생하고 ledger를 감사용으로 남긴다 | Parquet sink는 append라 reset 재생분이 기존 파일 옆에 쌓인다 — 원치 않으면 출력부터 비운다 |
| 끝없는 스트림 | `cursor.on_null: last_event_id`면 null cursor를 "따라잡음"으로 보고 마지막으로 커밋한 이벤트 id 다음부터 계속 폴링한다. 빈 폴링은 같은 ledger 행 하나로 합쳐진다 | 기본값(`end`)에서는 null cursor가 스트림을 영구 종료한다(`_hasta_exhausted`). `last_event_id`는 API가 이벤트 id를 cursor로 받아야 동작한다 |
| 처리량 | 같은 머신 회귀 기준 ~334k events/s(in-process, 네트워크 제외, [`benchmarks/RESULTS.md`](../benchmarks/RESULTS.md)) | 실제 REST 소스 처리량 — 네트워크 지연이 지배한다 |

**자격증명:** REST `headers`의 토큰은 `${ENV_VAR}`로 넣는다 — 스펙을 읽을 때 치환되므로
YAML에 비밀을 둘 필요가 없다. header *값*은 스트림 revision에 들어가지 않아 토큰을
교체해도 batch identity가 바뀌지 않는다(커밋 전 batch가 다른 identity로 두 번 쓰이지 않는다).
오류 메시지에는 URL의 비밀번호·쿼리 값이 마스킹되고 header 값은 나오지 않는다. URL 쿼리에 토큰을 넣으면 소스 식별자
(`rest_poll:<url>`)로 상태 DB에 저장되므로 header로 보내라. Outbox는 `dsn_env`로
DSN을 환경변수에서만 읽고, 오류 메시지에서 DSN을 마스킹한다.

## Ballista 분산 실행의 보장과 한계 (0.4)

Ballista는 **Iceberg 출력만** 원자적 production 결과로 인정한다. raw Parquet 출력은
preflight에서 거부된다.

| 항목 | 보장하는 것 | 보장하지 않는 것 |
|---|---|---|
| 결과 커밋 | 논리 run 하나당 run id로 태그된 Iceberg 스냅샷 하나. 재시도·다음 attempt는 기존 스냅샷을 재사용하고 다시 쓰지 않는다 | 전체 overwrite는 Iceberg 낙관적 동시성으로 충돌이 검출되지 않는다. "더 새로운 run이 이미 게시했는가" 검사와 커밋 사이의 짧은 창은 닫히지 않는다 |
| 입력 버전 | Iceberg 입력은 기록된 snapshot id로 읽는다. Parquet 입력은 목록 fingerprint(경로·크기·ETag)를 worker가 재계산해 다르면 실행을 거부한다 | Parquet fingerprint 확인과 Spark의 실제 읽기 사이에 파일이 바뀌는 경우 |
| staging | manifest/proof는 객체 스토리지 조건부 쓰기(S3 `If-None-Match`, GCS generation=0, Azure `If-None-Match`)로 한 번만 생성된다 | 조건부 쓰기를 지원하지 않는 S3 호환 스토리지 — probe가 "새 키가 이미 존재" 응답을 감지하면 거부하지만 모든 오동작을 잡지는 못한다 |
| 환경 검증 | `ballista plan --probe`가 spark-submit, API `/readyz`, 드라이버 SA RBAC, staging 쓰기·읽기, Iceberg 카탈로그, digest 고정 이미지를 실제로 확인한다 | 이미지 내부 내용 검증 — digest 고정만 확인한다. `allow_mutable_image: true`는 로컬·E2E 전용 |

`arsenal.yaml`의 `distributed:` 단계에서 `input_version: auto`는 실행할 때마다 입력 prefix의
목록 fingerprint로 바뀌고, run id도 그 값으로 정해진다 — 입력이 그대로면 같은 run을 reconcile하고,
바뀌었으면 새 run을 제출한다. `auto`는 Parquet 입력만 지원하며, 목록을 읽을 수 없으면 `arsenal run`은
제출 전에 실패하고 `arsenal status`는 `input-unresolved`를 보고한다.

### DuckDB ↔ Spark 동치성 (LogicalPlan v1)

같은 portable plan이 두 엔진에서 같은 결과를 내도록 Spark 렌더러를 DuckDB 의미에 맞췄고,
골든 corpus(`packages/ballista/tests/portable_corpus.py`)로 고정한다.

- rename된 컬럼은 두 엔진 모두 **맨 뒤로** 이동한다 (DuckDB `* EXCLUDE` 의미).
- `cast` 단계의 실수→정수는 반올림한다: DOUBLE은 half-to-even, DECIMAL은 half-away-from-zero.
- `decimal`은 `DECIMAL(38, 9)`이다.
- `concat()`은 portable이 아니다 — NULL 처리가 엔진마다 다르다. `||`를 쓴다.
- **맞추지 못한 것:** `derive`/`filter` 표현식 **안의** `CAST(... AS INTEGER)`는 문자열 그대로
  각 엔진에 전달되므로 Spark에서는 절사된다. 실수→정수 변환은 `cast` 단계로 하라.
- `dedup`은 두 엔진 모두 키당 **임의의** 행을 남긴다. 키 외 컬럼이 다른 중복은 결과가 엔진마다 다를 수 있다.
- **decimal 결과 폭이 다르다.** `DECIMAL(15,2)` 컬럼끼리 곱한 `derive` 결과가 DuckDB에서는
  `DECIMAL(18,4)`, Spark에서는 `DECIMAL(32,4)`가 된다(세 번 곱하면 `DECIMAL(18,6)` 대 `DECIMAL(38,6)`).
  값은 같다. TPC-H SF10 6,000만 행에서 Q1 합계가 두 엔진 모두 끝자리까지 일치했다
  ([local-lab.ko.md](local-lab.ko.md)). 출력 스키마를 고정해야 하면 `cast` 단계로 폭을 지정하라.

## Aquila 카탈로그의 보장과 한계 (0.5 preview)

| 항목 | 보장하는 것 | 보장하지 않는 것 |
|---|---|---|
| 멱등 | 같은 입력 재스캔 시 데이터셋·스키마 버전·간선 행 수가 늘지 않는다. 스펙이 입력을 바꾸면 그 스펙의 옛 간선을, 스캔한 디렉터리에서 스펙 파일이 지워지면 그 스펙의 간선·계약을 지운다 | 스캔 범위 밖으로 옮긴 스펙 — 파일 하나만 스캔하면 다른 스펙은 지우지 않는다. 데이터셋 행과 스키마 이력은 남긴다 |
| 정체성 | 같은 위치는 하나의 데이터셋(스킴 소문자, 끝 `/`·glob 제거, 쿼리·자격증명 제거) | 심볼릭 링크·마운트가 다른 두 경로, 대소문자를 무시하는 파일시스템의 같은 경로 |
| lineage | 스펙 선언 기반의 데이터셋 단위 간선, 순환 감지, 같은 위치에 쓰는 스펙이 둘 이상이면 경고 | 실제 읽기 관측(스펙에 없는 경로를 읽는 SQL), 컬럼 단위 lineage |
| 스키마 이력 | Pugio가 기록한 모든 스냅샷 + 로컬 Parquet footer(이름순 마지막 파일). `--remote`면 원격 Parquet footer, `--iceberg-uri`면 Iceberg 테이블이 거쳐 온 모든 스키마(처음 쓴 snapshot 시각). 버전 키는 schema hash | DuckDB·Postgres 데이터셋의 스키마. 원격 Parquet은 마지막 파일 footer만 본다. A→B→A로 돌아온 스키마는 한 버전으로 합쳐진다 |
| 계약·거버넌스 | 계약 해시 변경 감지, 최신 스키마와의 불일치 보고, 태그·deprecate·FTS 검색 | 강제 — 접근 제어는 서버 없이는 불가, 계약 강제는 Scutum의 몫 |
| 다른 도구에 대한 영향 | 상태 DB는 읽기 전용으로 열어 마이그레이션·백업·잠금을 일으키지 않는다 | 스캔과 동시에 쓰이는 WAL DB의 마지막 커밋 반영(다음 스캔에서 반영) |

## Trino에서 읽기: Iceberg sink와 Hive 외부 테이블 (0.6.5 experimental)

| 항목 | 보장하는 것 | 보장하지 않는 것 |
|---|---|---|
| Iceberg sink 멱등 | `merge_key`가 있으면 키 기준 upsert라 같은 batch를 다시 써도 결과가 같다. 없으면 append하고, 스냅샷에 unit id를 남겨 같은 unit을 두 번 append하지 않는다 | 스냅샷을 만료(expire)시킨 뒤의 append 중복 방지: unit id 기록이 스냅샷 이력에만 있다. 장기 보관 테이블에는 `merge_key`를 쓴다 |
| Iceberg sink 원자성 | batch 하나가 Iceberg 커밋 하나다. 다른 writer와 충돌하면 커밋이 실패하고 재시도된다 | upsert의 대용량 성능(대상 테이블에서 같은 키를 찾아 읽는다), 파티션·정렬 지정, compaction과 스냅샷 만료(엔진 쪽에서 한다) |
| Iceberg 스키마 | 첫 batch로 테이블을 만들고, 나중에 나타난 컬럼은 추가한다. 값이 전부 빈 컬럼은 문자열, 초·밀리초 timestamp는 마이크로초가 된다 | 컬럼 타입 변경·삭제. 타입이 충돌하면 그 batch는 실패한다 |
| 검증 범위 | SQLite 카탈로그와 로컬 warehouse의 실제 Iceberg 테이블에서 계약 테스트를 돌렸다 | **REST·Glue 카탈로그, S3, Trino에서의 실제 조회.** `pugio ddl`의 Hive DDL은 문장만 확인했고 Trino에서 실행해 본 적이 없다 |
| Hive 외부 테이블 | `pugio ddl`이 마지막으로 기록된 스키마로 `CREATE TABLE` 문을 출력한다 | 실행(직접 Trino에서 돌린다), 스키마가 바뀐 뒤의 `ALTER`. 외부 테이블은 스키마가 하나라, 파일마다 타입이 다르면 조회가 깨진다. CSV는 `source.column_types`로 고정한다 |

## Redshift sink의 보장과 한계 (0.6 experimental)

| 항목 | 보장하는 것 | 보장하지 않는 것 |
|---|---|---|
| 멱등 | batch를 임시 테이블에 넣고, 같은 `merge_key`의 기존 행을 지운 뒤 넣는다. 한 트랜잭션이라 실패하면 대상 테이블은 그대로다. 같은 batch를 다시 써도 결과가 같다 | **실제 Redshift 클러스터에서의 검증.** `load: insert` 경로는 같은 SQL을 받는 PostgreSQL에서 실행해 확인했고, `load: copy` 경로는 발행하는 SQL문만 확인했다 |
| 적재 방식 | `insert`: 다중 행 INSERT(문장당 최대 1,000행). `copy`: batch를 `staging_path`에 Parquet로 올리고 IAM 역할로 `COPY` | `insert`의 대량 적재 성능(수만 행 이상은 `copy`를 쓴다). staging 파일 삭제(재시도가 덮어쓰도록 unit별 이름으로 남는다. S3 lifecycle 규칙으로 지운다) |
| 타입 | 문자열은 `VARCHAR(65535)`(Redshift의 `TEXT`는 256자다), 날짜·timestamp·decimal·정수 크기별 매핑 | 중첩·배열·바이너리 타입, 기존 테이블의 컬럼 추가·변경(첫 batch로 만든 뒤에는 스키마가 맞아야 한다), sort key·dist key 지정 |
| 범위 | Pugio 파이프라인 | Hasta 스트림·CDC, Ballista 출력, 여러 writer의 동시 실행(직렬화 충돌은 재시도로 나타난다) |

## pugio transfer의 보장과 한계 (experimental)

`pugio transfer`는 소스 엔진이 쿼리 결과를 S3 Parquet으로 직접 내보내고(Redshift `UNLOAD`, Hive `INSERT OVERWRITE DIRECTORY`), 대상 Redshift가 `COPY`로 가져간다. 행은 `pugio` 프로세스를 거치지 않는다. 사용법은 [examples/transfer/README.md](../examples/transfer/README.md)에 있다.

| 항목 | 보장하는 것 | 보장하지 않는 것 |
|---|---|---|
| 멱등·재개 | unit(`split` 범위 하나)마다 export → load → done. load는 임시 테이블 COPY, 삭제, INSERT를 한 트랜잭션에서 처리해 실패하면 대상은 그대로다. 같은 unit을 다시 적재해도 결과가 같다. export가 끝나고 load가 실패한 unit은 재실행 때 export를 건너뛴다 | **실제 Hive·Redshift 클러스터에서의 검증.** 발행하는 SQL문과 상태 전이만 기록용 커넥션으로 확인했다. export 기록 뒤 S3 파일이 지워졌거나 소스 데이터가 바뀌었으면 저장된 export가 그대로 쓰인다(`pugio transfer run --reexport`로 다시 export한다) |
| 컬럼 매핑 | 대상 테이블의 컬럼 순서대로 COPY된다. 실행마다 첫 export 전에 쿼리 결과 컬럼 이름(`LIMIT 0`)과 대상 테이블 컬럼(`information_schema.columns`)을 위치별로 비교해, 다르면 아무것도 내보내지 않고 멈춘다. 같은 위치의 타입 계열(정수·실수·decimal·문자열·boolean·date·timestamp·timestamptz)도 비교한다. 정수→decimal만 허용한다(`check_types: false`는 이름만, `check_columns: false`는 둘 다 끈다) | 길이·정밀도 비교(`varchar`·`numeric`에 넘치는 값은 COPY에서 실패하고 롤백된다), 배열·map·`SUPER`·`time`·binary 타입(경고만 남긴다), Redshift가 타입을 정하지 못한 리터럴(`unknown`)의 타입, Hive에서 `LIMIT 0`이 작업 없이 끝난다는 보장(버전에 따라 짧은 작업이 돌 수 있다), 이름 기반 매핑(Redshift는 Parquet 컬럼을 위치로 적재하고, Hive 출력 컬럼 이름은 `_col0`…이다), 대상 테이블 생성·스키마 변경 |
| 범위 조건 | `SELECT * FROM (<query>) arsenal_src WHERE col >= lo AND col < hi`. 날짜는 `DATE '...'` 리터럴 | 파티션 pruning 보장(엔진의 predicate pushdown에 맡긴다. 느리면 `EXPLAIN`으로 확인한다), 타임존이 있는 timestamp 범위 |
| 빈 결과 | Redshift는 `pg_last_unload_count()`로 판단한다. Hive는 S3 폴더에 데이터 파일이 없고 `SELECT 1 FROM (<query>) LIMIT 1`도 비었을 때만 비었다고 본다. 파일은 없는데 행이 있으면(다른 경로에 쓴 경우) 실패한다. `replace`면 그 범위를 비우고, `merge`면 아무것도 바꾸지 않는다 | Hive staging 폴더에 `.hive-staging` 같은 잔여 객체가 남은 경우(COPY가 Parquet가 아닌 파일에서 실패하고 트랜잭션이 롤백된다) |
| 대상 테이블 | `CREATE TEMP TABLE (LIKE target)` 뒤 `INSERT ... SELECT *` | `IDENTITY`·기본값 전용 컬럼이 있는 테이블, `merge`에서 `merge_key`가 NULL인 행(매칭되지 않아 다시 적재할 때마다 중복된다), 예약어 이름의 `split.column`(따옴표 없이 쓰인다) |
| 실행 | 같은 transfer의 동시 실행은 lease로 막는다. 일시적 에러(연결 끊김)는 `max_attempts`까지 재시도한다. `query`나 target 설정을 바꾸면 unit id가 바뀌어 처음부터 다시 적재한다 | 클라이언트 연결이 끊긴 뒤의 재시도가 서버에서 아직 도는 첫 `UNLOAD`·`INSERT OVERWRITE`와 겹치지 않는다는 보장(같은 폴더에 두 실행의 파일이 섞일 수 있다. 의심되면 `--reexport`로 다시 돌린다), unit 병렬 실행(순서대로 하나씩 처리한다), staging 파일 삭제(S3 lifecycle 규칙으로 지운다), Airflow 등 스케줄러 연동(명령 하나라 `BashOperator`로 감쌀 수 있다) |

## 검증 게이트의 분리 정책

`validate.on_violation`의 `quarantine`은 unit(페이지·파일) 전체를 격리한다. 실데이터는 거의 모든
unit에 나쁜 행이 몇 개씩 있어서 이 정책으로는 적재가 0건이 될 수 있다
([실험](11-real-data-experiments.md)). `split`은 위반 행만 DLQ Parquet에 남기고 나머지를 적재한다. unit은 `done`이 되지만, DLQ에 행이 남아 있는 동안 `pugio status`는 `rejected_rows`를 출력하고 `arsenal status`는 alert를 낸다(0.6.14+). 원본을 고친 뒤 `pugio dlq retry`로 다시 적재하거나, 검토한 DLQ 파일을 지우면 풀린다.

- unit은 `done`이 된다. `pugio status --cost`의 행 수는 적재된 행만 센다.
- `unique` 규칙은 중복된 값의 모든 행을 걸러 낸다. 어느 쪽이 맞는지 알 수 없기 때문이다.
- 걸러진 행은 `pugio dlq list`에 보이지만 `dlq retry`로 되돌릴 수 없다(unit이 격리 상태가 아니다).
  원천을 고친 뒤 다시 넣으려면 `source.detect_changes`를 쓰거나 상태를 지우고 재수집한다.
- Scutum 계약(`contract`)에는 `split`이 없다. 계약 위반은 스키마 수준이라 행으로 나눌 수 없다.

## Pilum reverse ETL의 보장과 한계 (0.6 experimental)

| 항목 | 보장하는 것 | 보장하지 않는 것 |
|---|---|---|
| 전달 | 2xx 응답을 받은 레코드만 원장에 기록한다. 응답과 기록 사이에 죽으면 다음 실행이 같은 dispatch id(멱등 header)로 다시 보낸다 | exactly-once. 끝점이 멱등 키로 중복을 거르지 않으면 at-least-once다. Slack webhook은 거르지 않는다 |
| 변경 감지 | 키별 내용 해시로 새 키·바뀐 키·(mirror) 사라진 키만 보낸다. 토큰 교체·URL 변경은 재전송을 일으키지 않는다 | 끝점의 실제 상태 확인. 원장이 유일한 기억이라 밖에서 끝점을 고치면 모른다(`reset` 후 재전송으로 맞춘다) |
| 실패 | 4xx는 즉시 DLQ, 408/429/5xx·네트워크 오류는 backoff 재시도 후 `dlq.after_attempts`에 DLQ. 401/403과 연속 실패는 레코드 탓으로 세지 않고 실행을 멈춘다 | 자동 재투입. DLQ는 `pilum replay` 전까지 건너뛴다 |
| 안전장치 | 첫 실행 건수 상한, mirror 삭제 비율 상한, dispatch당 실행 하나 | 여러 호스트에 걸친 잠금(같은 파일시스템의 SQLite 잠금이다) |
| 자격증명 | `${ENV_VAR}`는 요청을 보낼 때만 읽고 원장·`status`에 남기지 않으며 오류 메시지에서 마스킹한다 | `body`·Slack `text` 안의 `${...}` 치환(의도적으로 하지 않는다). 레코드 내용은 끝점 응답 일부(200자)와 함께 DLQ에 남을 수 있다 |
| 규모 | 소스 전체를 메모리로 읽고 레코드당 요청 하나를 순차 전송한다 | bulk API, 병렬 전송, 메모리보다 큰 소스. OAuth 토큰 갱신, `arsenal run`·Aquila 연동도 없다 |

## 변환 스펙의 신뢰 경계

**`transform.yaml`을 작성할 수 있는 사람은 그 프로세스에서 SQL을 실행할 수 있는
사람과 같다.** dbt 모델과 동일한 신뢰 모델이다 — 스펙 작성자와 자격증명 소유자가
같은 사람이라는 전제 위에 서 있다.

방어하는 것과 하지 않는 것을 나눠 적는다:

| 위치 | 처리 | 이유 |
|---|---|---|
| 식별자(컬럼명·별칭·dedup 키) | 인용 + `"` 이스케이프 | 구조를 깨는 위치 |
| cast 타입 | 화이트리스트 8종, 그 외 `FatalError` | 구조를 깨는 위치 |
| 경로(input/output) | `'` 이스케이프한 SQL 리터럴 | 구조를 깨는 위치 |
| **`;` (문 구분자)** | **filter·derive·map·sql 전부 거부** | 래퍼를 닫고 **두 번째 문**을 여는 것을 막는다 |
| **표현식 삽입 지점** | **괄호로 감싼다** (`WHERE (…)`, `(…) AS "c"`) | 여분의 `)`가 스코프 탈출이 아니라 파싱 에러가 되게 |
| 표현식 *내용* | **검증하지 않는다** | 사용자 자신의 SQL — 파싱해서 막으려는 건 지는 군비 경쟁이고 탈출구를 망가뜨린다 |

마지막 줄의 결과로 **남아 있는 것**을 숨기지 않는다: 표현식 안의 서브쿼리는 유효한
SQL이므로, `derive`로 `(SELECT … FROM read_csv('/etc/passwd'))` 같은 로컬 파일 읽기가
가능하다. 이건 버그가 아니라 위 신뢰 모델의 직접적 귀결이다. 따라서:

- **스펙이 신뢰 경계를 넘는 순간 전제가 깨진다** — 공유 레시피 저장소, SaaS 래퍼,
  PR이 `transform.yaml`을 고칠 수 있는 CI. 그런 환경에서는 스펙을 코드와 동일하게
  취급해 리뷰해야 한다.
- `arsenal init <recipe>`로 배포되는 레시피는 이 저장소가 소유한 것만 사용한다.
  서드파티 레시피를 받아 실행하는 기능은 범위 밖이다.

## 관련 문서

- [01-scope.md](01-scope.md) — P0/P1/P2 범위 확정과 마일스톤별 DoD
- [07-cost-efficiency.md](07-cost-efficiency.md) — "줄여주지 못하는 비용" (정직한 한계선의 비용 관점)
- [roadmap.md](roadmap.md) — 도구별 문제 정의와 P0/P1/P2 원본 로드맵
- [reference/packaging.md](reference/packaging.md) — 패키징·PyPI 이름 확인 노트
