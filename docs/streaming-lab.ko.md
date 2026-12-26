# 스트리밍 실습: 서울 공공 피드에서 Iceberg, Spark, fons, Databricks까지

[English](streaming-lab.md)

명령 하나로 한 대의 머신에 작은 스트리밍 플랫폼을 띄우고 처음부터 끝까지 검증합니다.

```text
서울 피드 ─────► Redpanda ──► Hasta ──► Iceberg 카탈로그 `lab` ─────────► Spark SQL 모델
 bike, commerce,   피드마다      오프셋은 자기    MinIO 위 로컬 REST 카탈로그,    bike_station_5m, bike_shortage,
 parking           토픽 하나     체크포인트에,    또는 R2 Data Catalog            commerce_area_10m, commerce_type_10m,
 (또는 --mock)                   배치마다 스냅샷        │        │                parking_free_5m
                                                        │        └─ export.py: 하루치 Parquet ─► Databricks 볼륨
                                                        │                                       COPY INTO Delta, 같은 모델
                                                        └──── fons (DuckDB) ◄── Spark ──── Libra: Spark, DuckDB, Databricks
```

- **피드**([feed.py](../examples/streaming-lab/feed.py)): 모두 서울 열린데이터광장의 공공 데이터이고 인증키 하나(`SEOUL_API_KEY`)로 돕니다. `--mock`은 네트워크 없이 같은 모양을 만듭니다.
  - `bike`: 따릉이 대여소 상태(`bikeList`). 폴링마다 대여소 하나당 메시지 하나.
  - `commerce`: 실시간 상권현황(OA-22385). 주요 장소의 업종별 카드 결제(신한카드)를 10분마다 갱신합니다. 카드 혜택 카테고리(카페, 편의점, 영화 ...)와 맞춰 볼 테이블입니다.
  - `parking`: 시영주차장 실시간 주차대수(OA-21709). 주차장별 남은 자리.
  - `culture`, `prices`: 하루 한 번 가져옵니다. 문화행사 정보(공연, 전시: 문화 할인 혜택용)와 생필품 농수축산물 가격(할인이 원으로 얼마인지 계산용). 모델 `culture_events_current`, `market_prices_latest`가 가장 최근 스냅샷만 남깁니다. 물가 API는 조사일 순서만 지켜서 페이지끼리 겹칩니다. 실제로 받은 5,000건 중 서로 다른 기록은 3,400~3,800건 정도였습니다. 모델이 반복된 기록을 빼고, 페이지 사이에서 빠진 기록은 이후 폴링에서 들어올 때까지 비어 있습니다.
  이 네 피드는 API 레코드를 JSON 문자열 `payload` 컬럼에 통째로 둡니다. 모델이 거기서 필드를 꺼내므로, 제공처가 필드 이름을 바꿔도 원천 테이블은 그대로이고 모델 파일만 고치면 됩니다.
- **Hasta**([streams/](../examples/streaming-lab/streams/)): 피드마다 Kafka에서 Iceberg로 가는 스트림 하나. 오프셋은 Hasta 체크포인트에 있고, 배치마다 배치 ID가 붙은 스냅샷 하나를 만들기 때문에 커밋 직후 죽은 러너가 같은 배치를 두 번 넣지 않습니다.
- **카탈로그**: `LAB_CATALOG=local`(기본)은 MinIO 위에 Apache REST 카탈로그 fixture를 띄우고, `LAB_CATALOG=r2`는 Cloudflare R2 Data Catalog(대시보드 이름은 "Basin Catalog")를 씁니다. Hasta, Spark, fons가 모두 카탈로그를 `lab`이라 불러서 SQL 파일 하나가 Spark와 DuckDB에서 그대로 돕니다.
- **Spark**([sql/](../examples/streaming-lab/sql/)): Iceberg 런타임을 넣은 Spark 4.
- **fons**: 소스 `lab`은 Iceberg 카탈로그, 소스 `spark`는 Spark Connect입니다.
- **검증**([check.py](../examples/streaming-lab/check.py)): 토픽의 모든 메시지가 원천 테이블에 정확히 한 번 들어갔는지, Spark가 만든 따릉이 테이블과 fons로 DuckDB에서 같은 SELECT를 돌린 결과가 같은지, 상권과 주차 모델을 DuckDB로 다시 읽었을 때 원천 행이 한 번씩만 세어졌는지, 증분으로 만든 테이블이 전체 계산과 같은지 봅니다.
- **Databricks**([databricks/](../examples/streaming-lab/databricks/)): Free Edition 컴퓨트는 인터넷에 나갈 수 없어서 서버가 밀어 넣습니다. `export.py`가 fons로 하루치 원천 테이블을 Parquet으로 뽑아 Unity Catalog 볼륨에 올리고(Files API), `run.py`가 COPY INTO로 Delta 테이블에 적재한 뒤 같은 모델 파일을 SQL 웨어하우스에서 돌립니다.
- **Libra**: `./lab.sh libra`가 부족 기준을 바꾸고 그 변경이 결과를 어떻게 바꾸는지 Spark, fons, 그리고 변수가 설정돼 있으면 Databricks에서 보여 줍니다.

## 실행

Docker(Compose 포함), [uv](https://docs.astral.sh/uv/), 이 저장소 체크아웃, 그리고 fons 0.7.0 이상(`iceberg` 종류)과 `fons-spark` 플러그인이 `PATH`에 있어야 합니다(또는 `FONS=/path/to/fons`).

```bash
cd examples/streaming-lab
./lab.sh all        # 띄우기, 피드마다 가짜 데이터로 피드(30번), 스트림, 변환, 마지막에 검증
./lab.sh libra      # 부족 기준을 2대에서 4대로 바꾸면 무엇이 달라지는지
./lab.sh sql "select * from lab.seoul.commerce_type_10m order by payments_max desc limit 5"
./lab.sh down       # 멈추기(데이터는 남음). ./lab.sh clean은 볼륨까지 지웁니다
```

2026-12-24, 4 vCPU 클라우드 컨테이너에서 돌린 결과(이미지는 미리 받아 둠):

```text
{"bike":     {"topic_messages": 9000, "raw_rows": 9000, "raw_distinct_offsets": 9000},
 "commerce": {"topic_messages": 180,  "raw_rows": 180,  "raw_distinct_offsets": 180,  "model_readings": 180},
 "parking":  {"topic_messages": 3600, "raw_rows": 3600, "raw_distinct_offsets": 3600, "model_readings": 3600},
 "bike_station_5m_rows_spark": 1800, "bike_station_5m_rows_duckdb": 1800, "bike_station_5m_same": true,
 "bike_shortage_rows_spark": 94, "bike_shortage_rows_duckdb": 94, "bike_shortage_same": true, "ok": true}
```

`./lab.sh all`은 다섯 피드로 3분 26초(따릉이만 있을 때 57초) 걸렸습니다. 대기 중 메모리는 Spark 570 MB, 카탈로그 215 MB, Redpanda 150 MB, MinIO 75 MB이고, `./lab.sh transform`은 이미 떠 있는 Spark Connect 서버에서 돕니다. 모든 이미지에 `arm64` 빌드가 있어 ARM 서버(Oracle Ampere)에서도 돕니다.

처음 만든 `bike_station_5m.sql`은 `sum(bikes)`를 썼고 검증이 실패했습니다. DuckDB는 BIGINT 합계를 HUGEINT로 만들어 DOUBLE로 돌려주고, Spark는 BIGINT로 둡니다. 지금은 합계를 CAST합니다. 여러 엔진에서 돌릴 SQL은 결과 타입을 SQL에서 고정하세요.

## 잘못된 결과는 테이블에 올라가지 않습니다

`./lab.sh transform`은 모델을 `libra publish`로 돌립니다([models.yaml](../examples/streaming-lab/models.yaml)). 모델마다 테이블 옆에 먼저 만들어 검사하고, 통과한 결과만 테이블을 바꿉니다. 2026-12-25에 돌고 있는 실습 환경에서 확인한 것은 다음과 같습니다.

- **제공처가 필드 이름을 바꾼 경우.** `AREA_SH_PAYMENT_CNT`의 이름이 바뀐 상권 레코드 6건을 넣었습니다. 다시 만든 테이블에는 예전 값이 남아 있었지만 새 행 6건의 `payments_max`가 모두 비어 있었습니다. `commerce_area_10m`은 막혔고 정상이던 6행이 그대로 남았습니다. 이 필드를 쓰지 않는 `commerce_type_10m`은 게시됐습니다. SQL이 두 이름을 모두 읽게 고치자 다음 실행에서 12행이 값과 함께 게시됐습니다.
- **조인 때문에 행이 두 배가 된 경우.** `bike_station_5m`은 중복 키 600개로 막혔고, 이 테이블을 읽는 `bike_shortage`는 건너뛰었습니다.

막힌 결과는 다음 실행 전까지 `<테이블>__libra_audit`에 남아 있습니다. 의도한 변경이면 막은 지표를 적어 `./lab.sh transform commerce --accept columns_removed`처럼 다시 돌립니다. `./lab.sh databricks models`는 아직 이 검사 없이 Delta 테이블을 바꿉니다.

## 새로 바뀐 구간만 다시 만듭니다

원천 테이블을 5분이나 10분으로 묶는 모델 4개(`bike_station_5m`, `parking_free_5m`, `commerce_area_10m`, `commerce_type_10m`)는 [models.yaml](../examples/streaming-lab/models.yaml)에 `incremental`로 표시했습니다. `./lab.sh transform`은 지난 실행 뒤에 들어온 행이 걸친 구간만 다시 만들고, 늦게 도착한 행의 옛 구간도 함께 고칩니다. 나머지 3개는 최신 상태만 담아서 원천이 바뀌었을 때 전체를 다시 만듭니다. 동작 방식과 전체를 다시 만드는 경우는 [Libra 문서](../packages/libra/README.md#rebuild-only-what-changed)에 있습니다.

- 원천에 새 행이 없는 모델은 건너뜁니다. 하루 한 번 바뀌는 문화행사와 물가가 대부분 그렇습니다. 서로 읽지 않는 모델은 두 개씩 동시에 게시합니다(models.yaml의 `jobs`).
- `./lab.sh transform --full`은 전체를 다시 만듭니다. 업그레이드한 뒤 첫 실행은 저절로 전체를 만들고, 네 테이블을 하루 단위 파티션으로 나눕니다.
- `./lab.sh transform --verify`는 테이블을 바꾸지 않고 전체 계산 결과와 비교합니다. `./lab.sh check`에도 들어 있습니다. 실제 피드에서는 하루 한 번 돌리세요.

모의 데이터는 몇천 행뿐이라 빨라지지 않습니다. 따릉이 1,900만 행(대여소 2,740곳의 24일치, 로컬 카탈로그)에서는 검사까지 포함해 전체가 177초, 증분이 10초였습니다. R2에서는 실제 따릉이 약 97만 행으로 전체가 45~48초, 증분이 27~29초였습니다.

`./lab.sh incremental-check`는 가짜 데이터로 잘못되기 쉬운 경우를 시험합니다. 늦게 온 행, 바뀐 값, 사라진 키, 컴팩션, 원천에서 지운 행, 다른 작업이 고친 테이블을 하나씩 만들고 매번 전체 계산과 비교합니다. 자기 네임스페이스 `lab.libra_check`만 쓰고 끝나면 지웁니다.

## 피드가 얼마나 밀렸는지 보기

`./lab.sh lag bike`는 fons(0.8.0 이상)로 Redpanda와 원천 테이블을 함께 조회해 파티션별로 아직 적재하지 않은 메시지 수를 보여 줍니다. `hasta status streams/bike.yaml`은 가장 오래 기다린 메시지의 나이도 알려 주고, `--fail-on-alert`를 붙이면 경보일 때 종료 코드 1을 내서 타이머에 연결할 수 있습니다.

## 실제 서울 데이터

```bash
export SEOUL_API_KEY=...                      # data.seoul.go.kr 일반 인증키
./lab.sh feed commerce --real --probe         # 한 번만 호출, Kafka 없이 첫 레코드를 출력
./lab.sh feed parking --real --probe
./lab.sh feed bike --real                     # 계속 돕니다. 피드마다 프로세스 하나
./lab.sh stream bike 1000000                  # 또는 Hasta를 서비스 관리자 아래에서 계속 실행
```

서비스 이름과 필드 이름은 2026-12-24 실제 응답(`--probe`)으로 확인했고, 가짜 피드도 그 모양을 따릅니다. 서비스 이름이 바뀌면 `--probe`가 API 오류 코드를 보여 줍니다. 포털은 실시간 지하철 API에 하루 1,000번을 안내하고, 이 서비스들의 한도는 찾지 못했습니다. 인증키 화면에 나오는 한도를 확인하세요. 그때까지 기본 간격(`--interval`로 바꿈)은 세 피드를 합쳐 하루 1,000번 아래로 맞췄습니다(따릉이 600초, 상권 6곳 1,800초, 주차 600초: 하루 약 864번). 활용 갤러리에 서비스를 등록하면 제한이 풀립니다. 두 번째 키를 `SEOUL_API_KEY_2`에 넣으면 상권과 주차가 그 키를 쓰고 따릉이는 첫 키를 혼자 씁니다. 이때 기본 간격은 따릉이 300초, 상권 1,200초, 주차 600초입니다. 공공 데이터만 다루고, 개인 데이터(앱 이벤트, 사용자 위치)는 이 실습의 버킷에 넣지 마세요.

## R2 Data Catalog

Cloudflare 대시보드에서 카탈로그를 만들고(Basin Catalog 또는 R2 Data Catalog, 버킷도 함께 만들어 줍니다), 그 버킷에 Admin Read & Write를 준 R2 API 토큰을 만듭니다.

```bash
export LAB_CATALOG=r2
export R2_CATALOG_URI=https://catalog.cloudflarestorage.com/<account-id>/<bucket>
export R2_WAREHOUSE=<account-id>_<bucket>
export R2_CATALOG_TOKEN=...        # 저장소나 sources.yaml에 넣지 않습니다
./lab.sh up                        # Redpanda와 Spark만. MinIO와 로컬 카탈로그는 띄우지 않습니다
```

Hasta는 `PYICEBERG_CATALOG__LAB__TOKEN`에서, fons는 쿼리할 때 `${R2_CATALOG_TOKEN}`에서, Spark는 `.state/spark-defaults.conf`(디렉터리 권한 700)에서 토큰을 읽습니다. 데이터 파일은 카탈로그가 내주는 자격증명으로 읽는데, 이 자격증명은 토큰의 R2 권한을 그대로 따릅니다. 읽기만 하는 쪽에는 읽기 전용 토큰을 주세요.

## Databricks Free Edition

```bash
export DATABRICKS_SERVER_HOSTNAME=...  DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<id>
export DATABRICKS_TOKEN=...            # Libra의 databricks 엔진이 읽는 변수와 같습니다
./lab.sh databricks setup              # `workspace`에 스키마 seoul과 볼륨 landing
./lab.sh export --upload               # 어제(서울 시간). cron으로 매일 실행
./lab.sh databricks load               # COPY INTO: 파일마다 한 번만 적재
./lab.sh databricks models             # 실습의 sql/*.sql을 SQL 웨어하우스에서
./lab.sh libra                         # 이제 Databricks에서도
```

끝난 날을 내보내세요. COPY INTO는 이미 적재한 파일을 다시 올려도(행이 늘었어도) 건너뜁니다. 하루를 바꾸려면 다시 내보낸 뒤 `./lab.sh databricks load --day 2026-12-24`를 돌리세요. 그날 행을 지우고 그날 파일을 COPY INTO의 force 옵션으로 다시 적재합니다.

2026-12-24 Oracle 서버에서 실제 R2 테이블을 읽어 Free Edition 워크스페이스에 돌렸습니다(첫날이라 하루 일부). 따릉이 32,844행, 상권 24행, 주차 610행, 문화행사 10,000행, 가격 10,000행을 내보내고 올리고 적재했고, 모델 7개가 서버리스 SQL 웨어하우스에서 만들어졌습니다. Libra는 R2 위 DuckDB, Spark, Databricks에서 같은 결과를 냈습니다(부족 기준 2 → 4: 537 → 799행, 바뀐 뒤에만 있는 키 262개, 값이 바뀐 행 0). Free Edition 컴퓨트는 인터넷에 나갈 수 없고 웨어하우스는 쉬면 멈추지만, 서버가 하루 한 번 밀어 넣는 방식에는 둘 다 상관없습니다.

## 변환 SQL 쓰는 법

- 파일 하나에 `CREATE OR REPLACE TABLE <카탈로그>.<네임스페이스>.<테이블> USING iceberg AS SELECT ...` 하나, 이름은 카탈로그까지 적습니다. Libra는 이런 파일을 받아 SELECT만 돌리고, arche는 이 파일을 읽어 데이터 흐름 탭에 원천 → 집계 → 결과 테이블을 그립니다. arche는 아직 Hasta YAML을 읽지 않아 원천 테이블은 "저장소 밖에서 오는 테이블"로 나옵니다.
- 두 엔진이 똑같이 읽는 SQL(`floor`, `CAST`, 윈도 함수)을 쓰고, 집계 결과는 원하는 타입으로 CAST합니다.

## 다루지 않는 것

- 로컬 REST 카탈로그는 Apache의 테스트용 fixture이고 볼륨 위 SQLite 파일에 저장합니다. 여럿이 쓰는 카탈로그로는 `LAB_CATALOG=r2`를 쓰거나 Polaris, Lakekeeper로 돌리세요.
- Spark는 컨테이너 하나에서 로컬 모드로 돕니다. Kubernetes 위 Spark는 [Ballista 실습](local-lab.ko.md)입니다.
- 로컬 카탈로그에는 컴팩션과 스냅샷 만료 작업이 없어서, 오래 도는 append 스트림은 작은 파일을 많이 만듭니다. R2 Data Catalog는 켜 두면 둘 다 해 줍니다. 스냅샷은 죽은 러너가 다시 재생할 수 있는 기간보다 오래된 것만 만료하세요.
- 상권과 주차 모델은 Spark SQL(`get_json_object`)이라 DuckDB와는 비교하지 않습니다. DuckDB는 JSON 함수 이름이 다릅니다.
