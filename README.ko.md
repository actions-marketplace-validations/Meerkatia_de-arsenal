<a href="https://meerkatia.github.io/ko/"><img src="docs/assets/meerkatia.svg" width="168" alt="Meerkatia"></a>

[설치](https://meerkatia.github.io/ko/#install) · [통합 데모](https://meerkatia.github.io/ko/#demo) · [사용 가이드](https://meerkatia.github.io/ko/projects/de-arsenal/)

<img src="docs/assets/meerkatia.webp" width="160" height="160" alt="Meerkatia · 공방 · 공방장">

# DE Arsenal

### 중간에 멈춘 파이프라인, 멈춘 곳부터 다시 돈다

<img src="docs/assets/terminal/de-arsenal.gif" width="760" alt="실제 Bash 실행: arsenal check로 collect.yaml과 transform.yaml을 검증하고, arsenal run이 파일 1개를 받아 정리된 테이블을 쓰고, fons로 Parquet 결과를 조회해 주문 3건과 매출 159.49를 출력한 뒤, arsenal run을 다시 돌리면 끝난 파일은 건너뛰고(fetched=0 skipped=1) 같은 쿼리가 그대로 주문 3건과 매출 159.49를 내는 장면">

<sub>실제 Bash 실행 기록입니다. 설정을 검사하고, 파이프라인을 돌리고, 결과를 조회한 뒤 한 번 더 돌립니다. 끝난 파일은 건너뛰고 숫자는 그대로입니다. [녹화 방법](https://github.com/Meerkatia/meerkatia.github.io/tree/main/_demo/terminal)</sub>

**중간에 죽여도 이어서 돌고, AI가 고친 SQL까지 발행 전에 확인하는 데이터 파이프라인.**

파일·API·DB에서 Parquet로 수집하고 DuckDB로 정리한 뒤, 새 데이터가 기존 결과를 무엇을 바꾸는지
확인하고 나서 게시한다. 중간에 죽은 실행은 멈춘 곳부터 이어서 돌고, 행이 중복되지 않는다.
파이프라인은 YAML 파일이고 컴퓨터 한 대면 된다. 띄울 서버가 없다.

[English](README.md) | **한국어**

[![PyPI](https://img.shields.io/pypi/v/de-arsenal?label=de-arsenal)](https://pypi.org/project/de-arsenal/)
[![Python](https://img.shields.io/pypi/pyversions/de-arsenal)](https://pypi.org/project/de-arsenal/)
[![CI](https://github.com/Meerkatia/de-arsenal/actions/workflows/ci.yml/badge.svg)](https://github.com/Meerkatia/de-arsenal/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

## 1분 만에 써 보기

```bash
uv tool install de-arsenal          # 또는: pip install de-arsenal
arsenal init csv-cleanup            # input/에 샘플 CSV가 든 프로젝트를 만든다
arsenal run                         # 수집 후 변환
arsenal query "SELECT * FROM './data/clean/*.parquet' LIMIT 10"
```

샘플은 4행이고, 그중 한 행은 완전히 같은 중복이며 우편번호가 `0`으로 시작한다. 결과는 3행이고
우편번호의 앞자리 0이 그대로 남는다.

```text
┌───────┬──────────┬─────────┬────────┐
│  id   │ customer │   zip   │ amount │
│ int64 │ varchar  │ varchar │ double │
├───────┼──────────┼─────────┼────────┤
│     1 │ Alice    │ 02139   │   42.5 │
│     2 │ Bob      │ 94105   │   17.0 │
│     3 │ Carol    │ 01234   │  99.99 │
└───────┴──────────┴─────────┴────────┘
```

CI가 변경마다 같은 `init`과 `run`을 실행한다(`tests/e2e/test_recipes.py`).

아무것도 설치하지 않고 해 보려면 명령 앞에 `uvx --from de-arsenal`을 붙인다. 예:
`uvx --from de-arsenal arsenal init csv-cleanup`. [uv](https://docs.astral.sh/uv/)만 있으면 된다.

자기 데이터로 하려면 `input/sample.csv`를 바꾸거나, `collect.yaml`이 내 파일을 가리키게 하고
`transform.yaml`에 정리된 테이블에 남길 내용을 적는다. `arsenal check`는 아무것도 실행하지 않고
두 파일을 검사하고, `arsenal run`을 다시 하면 새로 생긴 것만 처리한다.

### 에이전트로 시작하기

Python 3.11 이상과 별도 CLI가 필요하다. 터미널에서 `arsenal --version`이 실행되지 않으면
`uv tool install de-arsenal`을 실행하고 `uv tool update-shell` 후 터미널을 다시 연다.

**Claude Code**

```text
/plugin marketplace add Meerkatia/skills
/plugin install de-arsenal@meerkatia
```

**Codex**

```sh
codex plugin marketplace add Meerkatia/skills
codex plugin add de-arsenal@meerkatia
```

Codex를 재시작한다. 두 에이전트 모두 다음과 같이 요청할 수 있다.

> 빈 폴더에 샘플 CSV 프로젝트를 만들고 두 번 실행해서 중복이 늘지 않는지 확인해 줘.

> 이 폴더의 엑셀 파일들을 하나로 합치고 중복을 빼 줘.

에이전트가 스펙을 쓰고 실행한 뒤 행 수로 보고한다. 다른 에이전트는
[에이전트에게 말로 시키기](#에이전트에게-말로-시키기)를 본다.

## 무엇을 해 주나

![API 80페이지를 받다가 kill -9로 죽인 뒤 같은 명령을 다시 실행: 30페이지는 건너뛰고 50페이지를 받아 80,000행, 중복 ID 없음](docs/assets/kill-rerun.gif)

- **언제 죽여도 된다.** 페이지·파일·batch 하나의 쓰기가 끝날 때마다 기록한다. Ctrl-C나
  `kill -9`로 멈춘 뒤 다시 실행하면 끝난 단위는 건너뛴다. 실제 API와 데이터로 강제 종료를 넣은
  실험 4개에서 재실행 결과의 중복·누락 행은 **0**이었다([실데이터로 검증한 것](#실데이터로-검증한-것)).
- **반영하기 전에 변화를 본다.** `arsenal dataset preview`가 새 데이터로 추가·삭제·수정될 행을
  전후 값과 함께 세고, `apply`는 본 것과 똑같을 때만 게시한다.
- **조용한 성공이 없다.** 매칭되는 파일이 없는 경로, 파라미터와 맞지 않는 페이지네이션 모드,
  파일마다 타입이 다른 컬럼은 에러나 경고가 된다. 한때 "성공"으로 끝났던 실데이터 버그 5개는
  지금 테스트로 남아 있다.
- **숨기는 게 없다.** 스펙은 평범한 YAML이고, `gladius compile`이 변환이 실행할 DuckDB SQL을
  출력하며, 모든 결과는 작업 디렉터리의 일반 파일이다.
- **스트림도 읽는다 (1.6.0).** Hasta가 Kafka나 Redpanda 토픽을 마이크로배치로 읽고, offset은
  batch를 다 쓴 뒤에만 자기 체크포인트에 옮긴다. 실제 Redpanda 브로커에서 프로듀서가 계속 쓰는
  동안 쓰기와 체크포인트 사이에서 8번 죽였는데, 주문 20,000건이 모두 정확히 한 번씩 들어왔다
  (`pip install "de-hasta[kafka]"`, [Hasta README](packages/hasta/README.md#kafka-and-redpanda)).
- **바뀐 것이 없으면 건너뛰는 게시 (1.10.0).** 모델이 읽는 테이블이 모두 지난번 게시 때와 같으면
  `libra publish`가 그 모델을 만들지 않고 넘어간다. `--jobs 2`를 주면 같은 테이블을 쓰지 않는 모델을 동시에
  게시한다. Cloudflare R2에서 모델 7개를 처음 게시할 때는 4분 넘게 걸렸고, 새 데이터가 없을 때는 14초가 걸렸다.
  Iceberg를 쓰는 Spark에서 돈다([사용법](packages/libra/README.md#skip-what-did-not-change-and-publish-side-by-side)).
- **바뀐 구간만 다시 만드는 모델 (1.9.0).** 모델에 Iceberg 원천과 시간 구간을 적으면 `libra publish`가
  새 행이 걸친 구간만 다시 만들고, 늦게 온 행의 옛 구간까지 검사한 뒤 합친다. 어떤 행이 새것인지 확실하지
  않으면 이유를 알리고 전체를 다시 만든다. `--verify`는 테이블을 전체 계산과 비교한다. Iceberg를 쓰는
  Spark에서 돈다([사용법](packages/libra/README.md#rebuild-only-what-changed)).
- **SQL 모델을 검사한 뒤 테이블 교체 (1.8.0).** `libra publish`가 모델을 테이블 옆에 먼저 만들어 지금
  테이블과 비교하고, 통과할 때만 바꾼다. 행이나 컬럼이 사라졌는지, 값이 통째로 빈 컬럼이 있는지, 키가 겹치는지
  본다. Iceberg를 쓰는 Spark와 DuckDB에서 돈다([사용법](packages/libra/README.md#publish-a-model-only-if-its-result-passes)).
- **얼마나 밀렸는지 말하는 스트림 (1.8.0).** `hasta status`가 아직 읽지 못한 Kafka 메시지 수를 세고,
  `on_bad_message: quarantine`은 깨진 메시지만 따로 빼고 스트림을 계속 돌린다.
- **스트림을 Iceberg로 (1.7.0).** Hasta가 배치마다 배치 id를 단 Iceberg 스냅샷 하나를 쓴다. 죽은 뒤 다시
  돌린 배치는 두 번 붙지 않는다(`pip install "de-hasta[iceberg]"`). [스트리밍 랩](docs/streaming-lab.ko.md)은
  서울시 공공 데이터를 Redpanda, Hasta, Iceberg(로컬 또는 Cloudflare R2 Data Catalog)를 거쳐 Spark SQL까지
  흘리고, 메시지가 모두 한 번씩 들어왔는지와 같은 SQL 파일에서 Spark와 DuckDB 답이 같은지 fons로 확인한다.
- **같은 YAML을 Spark에서도.** [로컬 랩](docs/local-lab.ko.md)은 TPC-H 데이터로 같은 변환을 DuckDB와
  Spark on Kubernetes에서 돌려 답을 비교한다. 4 vCPU 머신 한 대, 5,914만 행에서 DuckDB 10.1초,
  Spark 104.7초였고 TPC-H Q1은 모든 그룹이 같았다.
- **노트북에서도 빠르다.** 4 vCPU 머신에서 955만 행을 4.0초에 적재하고, 1,970만 행을 6초에 변환했다.

sink별·도구별로 무엇을 보장하고 무엇을 보장하지 않는지는 [docs/08-limits.md](docs/08-limits.md)에
있다. 기본은 컴퓨터 한 대에서 돈다. 데이터가 한 대를 넘으면 Ballista가 같은 변환을 Spark on Kubernetes에서
돌린다. 다른 도구와의 비교는 아직 없다.

## 쓰는 방법 네 가지

| 가진 것 | 쓰는 것 | 볼 곳 |
|---|---|---|
| 주기적으로 수집하고 정리할 소스 | YAML 스펙으로 된 프로젝트를 `arsenal run`으로 실행 | [1분 만에 써 보기](#1분-만에-써-보기), 그다음 [예제](#예제) |
| 게시된 결과를 바꾸기 전에 검토해야 하는 파일이나 테이블 스냅샷 | `arsenal dataset`. YAML이 필요 없다 | [검토한 뒤 게시하기](#검토한-뒤-게시하기) |
| 실제 데이터로 확인해야 하는 SQL 변경(AI가 고친 것 포함) | `libra diff` (1.0 신규) | [SQL 변경이 데이터를 어떻게 바꿨는지 보기](#sql-변경이-데이터를-어떻게-바꿨는지-보기) |
| 말로 하는 요청 | 에이전트 스킬. 스펙을 대신 쓰고 실행한다 | [에이전트에게 말로 시키기](#에이전트에게-말로-시키기) |

모두 작업 디렉터리에 평범한 파일(스펙, 결과, 기록)을 남긴다.

## 제품군: AI가 바꾼 코드와 데이터를, 믿기 전에 확인한다

DE Arsenal과 [arche](https://github.com/Meerkatia/arche)는 하나의 생각으로 묶여 있다. **AI가 바꾼
코드와 데이터를, 믿기 전에 확인한다.**

| 질문 | 도구 |
|---|---|
| 이 코드 변경이 어디까지 닿나? 어느 파일·테이블·컬럼인가? | **arche**: 소스 줄로 근거를 대는 레포 지도, 컬럼 lineage와 변경 영향 |
| 그 SQL 변경으로 결과 데이터가 얼마나 달라졌나? | **libra** (`de-libra`): 웨어하우스 안에서 이전·이후 SQL을 둘 다 돌려 결과를 비교 |
| 확인한 데이터를 안전하게 게시하고 계속 돌릴 수 있나? | **arsenal**: 검토 후 게시하는 데이터셋, 중복 없이 이어서 도는 파이프라인 |

각 도구는 혼자서도 동작한다. 함께 쓰면 arche가 변경이 닿는 컬럼을 찾고, libra가 그 컬럼에
무슨 일이 생겼는지 재고, arsenal이 검토한 것만 게시한다.

## 검토한 뒤 게시하기

계속 바뀌는 CSV·JSONL·Parquet·Excel 폴더가 있을 때, `arsenal dataset`은 새 파일이 무엇을 바꾸는지
먼저 보여 주고 그다음에 교체한다. 데이터셋 하나에 작업 폴더 하나를 쓴다.

```bash
arsenal dataset preview --files 'input/*.csv' --key id    # 아무것도 쓰지 않는다. 변경 내용과 version을 출력
arsenal dataset apply   --files 'input/*.csv' --key id --expect <version>
arsenal dataset preview                                    # 다음부터는 저장된 규칙을 쓴다
arsenal status                                             # 마지막 성공, 데이터 기간, 실패 여부
```

미리보기는 파일을 마지막 게시 결과와 비교해 `added`, `removed`를 세고, `--key`가 있으면
`updated`를 전후 값과 함께 보여 준다. `apply`는 게시된 스냅샷 전체를 한 트랜잭션으로
교체한다(`.arsenal/dataset.duckdb`의 `published` 테이블). `--expect`는 내가 본 미리보기 이후에
파일이나 게시 결과가 바뀌었으면 게시를 거부한다.

| 옵션 | 효과 |
|---|---|
| `--key <열>` | 이 열로 행을 맞춰서, 수정된 행이 `updated`로 보인다. 값이 유일하고 비어 있지 않아야 한다 |
| `--distinct` | 모든 열이 같은 행을 하나만 남긴다. 없으면 반복된 행을 그대로 둔다 |
| `--time-column <열>` | 데이터가 덮는 첫 시각과 마지막 시각을 보고한다 |
| `--measure <열>` | 숫자 열의 합계와 그 변화를 보고한다 |
| `--max-age-hours <n>` | 바뀐 입력이 이 시간 넘게 게시되지 않으면 `arsenal status`가 exit 1을 낸다 |
| `--postgres-table <schema.table>`과 `--postgres-dsn-env <변수>` | `apply`가 그 Postgres 테이블의 행도 스냅샷으로 한 트랜잭션 안에서 교체한다. `de-arsenal[postgres]`가 필요하고 스키마는 미리 있어야 한다 |

- Excel(`.xlsx`·`.xlsm`·`.xlsb`·`.xls`)은 `de-arsenal[excel]`이 필요하다. 첫 시트를 CSV처럼
  문자열로 읽어 앞자리 0이 남는다. `~$` 잠금 파일은 건너뛴다.
- 폴더에서 빠진 파일은 다음 게시에서 제외된다. 원본에서 지워진 행은 `removed`로 보고된다.
- 실패하거나 거부된 게시는 마지막 성공 결과를 그대로 둔다. `arsenal status`는 다음 성공한
  게시 전까지 `failed`를 보고한다.
- `--postgres-table`을 쓰면 Postgres 테이블을 먼저 쓴다. 여기서 실패하면 게시가 실패하고
  Postgres 테이블과 로컬 게시 결과 모두 이전 스냅샷으로 남는다. 오류 메시지에 DSN은 나오지
  않는다. 테이블에 걸린 뷰와 권한은 게시해도 유지된다. 이미 있는 테이블은 스냅샷과 열·타입이
  같아야 한다. Postgres 커밋 직후 로컬 커밋이 실패하는 경우 하나만 예외이며
  [docs/08-limits.md](docs/08-limits.md)에 적었다.
- 게시된 것과 열이나 타입이 다르면 거부한다. 한 스냅샷에서 모든 행이 비어 있는 열은 타입
  변경으로 보지 않는다.
- `de-arsenal[catalog]`이 있으면 `aquila scan` 뒤에
  `aquila lineage published --direction up --format mermaid`가 입력에서 게시 결과까지의 경로를
  행 수, 데이터 기간, 최근 시도와 함께 그린다.

DB 테이블을 이렇게 게시하려면 먼저 스냅샷 파일로 내보낸다.
[Cloudflare D1 예제](examples/real-world/d1-snapshot/README.md)에 읽기 전용 내보내기 스크립트와
운영 테이블로 돌린 기록이 있다.

## SQL 변경이 데이터를 어떻게 바꿨는지 보기

AI 어시스턴트가 JOIN이나 `SUM`을 고치면, 테스트는 통과해도 숫자는 달라질 수 있다.
`libra diff`(패키지 `de-libra`, 1.0 신규)는 이전 SQL과 새 SQL을 **웨어하우스 안에서**
둘 다 돌리고, 집계된 차이만 가져온다. 행 수, 중복 키, 컬럼별로 값이 바뀐 건수 같은 것들이다.
기본 설정에서는 원본 행이 웨어하우스 밖으로 나오지 않는다.

![git diff로 TPC-H 매출 모델에서 필터 한 줄을 지운 뒤 libra diff를 실행: 행 수는 9,978로 같고 중복 키도 없지만 4,402행의 값이 바뀌었고 매출은 393,546,450.91 늘었으며, 9번째 줄에서 지운 필터를 원인 후보로 짚는다](docs/assets/libra-diff.gif)

이 실행을 따라가는 글: [Libra: SQL을 바꾸면 결과가 어떻게 달라지는지 머지 전에 확인하기](https://meerkatia.github.io/ko/projects/de-arsenal/blog/libra-check-sql-change/)

```bash
uv tool install de-libra
libra diff --before old.sql --after new.sql --key o_orderkey --engine databricks
```

Databricks 서버리스 SQL warehouse에서 `samples.tpch`로 실제로 돌린 결과다. 새 쿼리는
`lineitem`에 LEFT JOIN을 하나 더했다.

```text
rows                      102,941 -> 191,045 (+88,104)
o_orderkey duplicates     0 -> 88,104
keys not compared         88,104 (duplicated on a side)
  o_totalprice            14,837 changed, total 15,561,679,365.10 -> 33,620,449,108.80
```

JOIN 때문에 품목이 여러 개인 주문이 전부 중복됐고, 매출 합계가 두 배 넘게 부풀었다. 쿼리가
돌아가는지만 보는 테스트는 통과했을 변경이다.

- **원인 줄을 짚는다.** arche 스냅샷 두 개(`--arche DIR --arche-base DIR`)를 주면 각 차이가
  원인일 가능성이 높은 코드 변경을 가리킨다. 예:
  `<- likely models/orders.sql:7 (added: JOIN key orders.order_id, refunds.order_id)`. 정적 분석에서
  나온 후보이지 증명이 아니며, 출력에도 그렇게 적힌다.
- **입력:** 파일 하나를 Git 리비전과 비교(`--git main`)하거나 두 파일(`--before`/`--after`)을
  비교한다. `--where`로 양쪽을 같은 범위로 좁힌다.
- **엔진:** DuckDB, Databricks, Snowflake 모두 실제 실행으로 검증했다(Databricks Free Edition과
  Snowflake 체험 계정, TPC-H 샘플). 키와 contract 컬럼은 대소문자를 가리지 않으므로
  `--key o_orderkey`가 Snowflake의 `O_ORDERKEY`를 찾는다.
- **CI와 에이전트:** `--fail-on 'dup_keys>0'`이면 0이 아닌 종료 코드로 끝나고,
  `--format text|json|markdown`으로 PR 코멘트든 에이전트든 같은 숫자를 받는다.
- **양쪽을 채점한다.** `--contract orders.yaml`(타입, null 허용, 유일성, 범위, 허용 값)의 규칙마다
  이전·이후 결과에서 위반 건수를 웨어하우스 안에서 세고, Censor의 A+~F 등급으로 매긴다.
  예: `contract orders  10/10 (A+) -> 8/10 (B)`, `broken: order_id unique  0 -> 173 violating`.
  `--fail-on 'contract_broken>0'`이면 CI를 멈춘다.
- **오프라인 리포트.** `--html report.html`이 파일 하나를 만든다(라이트·다크). 숫자는 모두 내장된
  JSON에서 나오고, 사람이나 에이전트가 덧붙인 메모(`--notes`)는 "측정값 아님" 상자에 들어간다.

**PR에서 쓰기.** 이 저장소는 GitHub Action이기도 하다. SQL 파일을 바꾼 PR마다 이 리포트를 댓글로 달고, 이후
push 때 같은 댓글을 고친다.

```yaml
- uses: actions/checkout@v7
  with:
    fetch-depth: 0
- uses: Meerkatia/de-arsenal@v1.10.0
  with:
    sql: models/orders.sql
    key: o_orderkey
    fail-on: dup_keys>0
```

엔진별 설정과 전체 실행 기록: [packages/libra/README.md](packages/libra/README.md).
입력값, 웨어하우스 인증 정보, 포크 PR 처리는 같은 README에 있다.
CI는 통과했지만 매출을 다섯 배로 부풀린 JOIN을 Action이 잡아낸 예시:
[글](https://meerkatia.github.io/ko/join-five-times-revenue/),
[KooEric/libra-demo#1](https://github.com/KooEric/libra-demo/pull/1).

에이전트가 변경을 확인할 때도 Libra를 쓰면 토큰이 덜 듭니다. fons 벤치마크에서 모델 변경 5건(결과가 바뀌지 않는 리팩터링 1건 포함)이 결과를 어떻게 바꾸는지 물었더니, 두 방법 모두 15/15를 맞혔습니다. fons 소스에서 `libra diff`를 한 번 호출하고 arche가 짚은 줄을 받은 에이전트는, `sqlite3`와 `git`으로 쿼리를 직접 짠 에이전트보다 입력 토큰이 29%, 비용이 32% 적었고 DB에 직접 접근하지도 않았습니다. 숫자와 실행 기록: [Meerkatia/fons bench/tokens](https://github.com/Meerkatia/fons/tree/main/bench/tokens#checking-a-change-before-it-is-merged-with-libra).

## 에이전트에게 말로 시키기

> 이 폴더의 엑셀 파일들을 하나로 합치고 중복을 빼 줘.

![de-arsenal 플러그인을 붙인 Claude Code에 cp949 직원 CSV 세 개를 합치고 사번 중복을 빼 달라고 한 화면: 파일을 프로파일하고 UTF-8 사본을 만든 뒤 480행에서 400건, 사번 앞자리 0 유지를 보고하고, 물어본 뒤 결과를 저장](docs/assets/agent-excel-merge.gif)

에이전트 스킬이 데이터를 살펴보고, 스펙을 쓰고, 실행한 뒤 행 수로 보고한다. 스펙은 평범한
YAML로 남는다. 사람이 직접 고칠 수 있고, `arsenal check`가 아무것도 실행하지 않고 모든 스펙을
검증한다.

작업을 돌릴 머신에 CLI를 한 번 설치하고, 쓰는 에이전트에 스킬을 넣는다.

| 어디서 | 입력할 것 |
|---|---|
| 터미널 (CLI) | `uv tool install de-arsenal` (또는 `pip install de-arsenal`) |
| Claude Code | `/plugin marketplace add Meerkatia/skills` 다음 `/plugin install de-arsenal@meerkatia` |
| Codex | `codex plugin marketplace add Meerkatia/skills` → `codex plugin add de-arsenal@meerkatia` |

그다음 데이터가 있는 폴더에서 새 세션을 열고 하고 싶은 일을 말하면 된다. 예:

| 이렇게 말하면 | 에이전트가 하는 일 |
|---|---|
| "input 폴더 CSV들 정리하고 중복 빼 줘" | 파일을 살펴보고 `collect.yaml`과 `transform.yaml`을 써서 실행한 뒤, 들어간 행과 나온 행을 보고한다 |
| "이 API에서 매일 아침 새 것만 받아오게 해 줘" | 페이지네이션이 들어간 수집 스펙과 스케줄(cron, 작업 스케줄러, GitHub Actions)을 만든다 |
| "새 파일로 바꾸기 전에 뭐가 바뀌는지 보여 줘" | `arsenal dataset preview`로 추가·삭제·수정될 행을 보여 준다 |
| "이 SQL 고친 게 결과를 어떻게 바꾸는지 확인해 줘" | `libra diff`로 고치기 전과 후를 돌려서 바뀐 행과 컬럼을 보고한다 |
| "어제 실행이 왜 실패했어?" | 에러와 실행 기록을 읽고 고칠 방법을 알려 준다 |

에이전트가 만든 것은 모두 읽고 고칠 수 있는 파일로 남고, `arsenal dataset apply`는 미리 본 내용과 같을 때만 게시한다.
Claude Code 플러그인은 파이프라인 단계별 스킬 12개(`start`, `ingest`, `stream`, `transform`,
`dispatch`, `trust`, `detect`, `evaluate`, `verify`, `ask`, `operate`, `doctor`)를 설치한다. Codex는 같은 문서로
만든 스킬 하나(`skills/de-arsenal/`)를 받는다. 같은 문서로 ChatGPT·Claude 업로드용 스킬 ZIP과, Codex·Cursor·Copilot·로컬 모델 에이전트가 읽는 `AGENTS.md`와
Cursor 규칙도 만든다. 설치
방법과 실행해 본 범위는 [docs/agent-skills.md](docs/agent-skills.md)에 있다.
반복 작업은 그 작업을 돌리는 머신에 프로젝트를 둔다.

## 도구

`arsenal`은 프로젝트 전체를 실행한다. 그 아래 도구들은 각자 따로 설치해 쓸 수 있고,
서로 Parquet 파일로만 데이터를 주고받는다.

| 도구 | 하는 일 | 패키지 | 상태 |
|---|---|---|---|
| **Arsenal** | 프로젝트 CLI: `init`, `check`, `run`, `status`, `query`, `peek`(가린 미리보기). 파일을 검토하고 게시하는 `dataset`. 시작용 레시피 3종 | `de-arsenal` | stable |
| **Pugio** | 수집: REST, CSV/JSONL/Excel, DB, dlt 소스 → Parquet, DuckDB, Postgres, S3/GCS, Redshift·Iceberg(둘 다 experimental). `pugio transfer`: 행을 가져오지 않고 Hive/Redshift 쿼리 → S3 → Redshift `COPY`([experimental](examples/transfer/README.md)) | `pugio` | stable |
| **Gladius** | YAML 변환을 DuckDB SQL로 컴파일. 증분 실행, Python UDF, 즉석 쿼리 | `de-gladius` | stable |
| **Libra** | SQL 변경의 데이터 비교: 이전·이후 SQL을 DuckDB·Databricks·Snowflake 안에서 돌려 집계된 차이(행 수, 중복 키, 바뀐 값)만 가져온다. arche 스냅샷 두 개를 주면 차이마다 원인일 가능성이 높은 코드 변경을 짚는다. 1.0 신규 | `de-libra` | experimental |
| **Onager** | 로컬 Parquet의 small-file compaction과 격리 백필 | `de-onager` | beta |
| **Scutum** | 라이브러리: Arrow 데이터 계약과 파일 잠금 (Pugio가 사용) | `de-scutum` | beta |
| **Scorpio** | 라이브러리: freshness 판정과 스트림 상태 (`status` 명령들이 사용) | `de-scorpio` | beta |
| **Spatha** | 라이브러리: 의존성·신호·우선순위·실행 window로 지금 실행할 태스크를 고른다. 스케줄러 데몬은 없다 | `spatha` | beta |
| **Hasta** | 스트리밍: cursor API·Kafka/Redpanda 토픽 마이크로배치, Postgres outbox CDC | `de-hasta` | beta |
| **Ballista** | Gladius 변환을 Spark/Kubernetes에서 실행하고 Iceberg에 커밋 | `de-ballista` | beta |
| **Aquila** | SQLite 파일 하나로 된 카탈로그: 데이터셋, 스키마 이력, lineage(`arsenal dataset` 게시 포함), 계약, 태그 | `de-aquila` | preview |
| **Augur** | 자연어 질문을 SQL로. eval 하네스 포함. Claude·OpenAI·로컬 모델 | `de-augur` | experimental |
| **Pilum** | Reverse ETL: 바뀐 레코드를 HTTP 끝점과 Slack으로, 변경당 한 번 보낸다 | `de-pilum` | experimental |
| **Censor** | 감사: 프로젝트를 파일로 채점하고, `--tier standard`는 실행 상태와 데이터도 읽는다. 읽기만 하고, 고칠 곳을 근거와 함께 알려 준다. `arsenal eval`로도 실행 | `de-censor` | experimental |
| **Vigil** | 탐지: 정규화된 보안 로그에 룰 파일을 실행하고, alert를 한 번만 기록하며, 룰이 없는 ATT&CK 기법을 알려 준다. CloudTrail 레시피 포함 | `de-vigil` | experimental |

**stable**: 같은 minor 안에서는 YAML 필드가 추가만 되고, 상태 파일은 앞으로 마이그레이션된다.
**beta**: 동작하고 테스트되지만 이 저장소 밖 사용 사례가 적다.
**preview / experimental**: 형식과 명령이 어느 릴리스에서든 바뀔 수 있다.
이 약속은 stable로 표시한 도구에만 해당한다. 릴리스마다 바뀐 것은 [CHANGELOG](CHANGELOG.md)에 있다.

## 설치

| 하고 싶은 것 | 설치 |
|---|---|
| 수집·변환·쿼리·레시피 | `uv tool install de-arsenal` |
| …+ Excel 입력 (`.xlsx`·`.xlsm`·`.xlsb`·`.xls`) | `uv tool install "de-arsenal[excel]"` |
| …+ Postgres sink, 또는 `arsenal dataset`의 Postgres 게시 | `uv tool install "de-arsenal[postgres]"` |
| …+ Redshift sink | `uv tool install "de-arsenal[redshift]"` |
| …+ `pugio transfer`의 Hive 소스 | `uv tool install "de-arsenal[redshift,hive]"` |
| …+ Iceberg sink (Trino에서 조회) | `uv tool install "de-arsenal[iceberg]"` |
| …+ 스트리밍·CDC (Hasta) | `uv tool install "de-arsenal[streaming]"` |
| …+ Spark on Kubernetes 실행 (Ballista) | `uv tool install "de-arsenal[distributed]"` |
| …+ 카탈로그 (Aquila) | `uv tool install "de-arsenal[catalog]"` |
| …+ reverse ETL (Pilum) | `uv tool install "de-arsenal[dispatch]"` |
| …+ `arsenal eval` 프로젝트 감사 (Censor) | `uv tool install de-arsenal --with de-censor` |
| SQL 변경을 웨어하우스 데이터로 확인 (Libra) | `uv tool install de-libra` |
| …+ 보안 로그 탐지 룰 (Vigil) | `uv tool install de-vigil` |
| …+ dbt·dlt 프로젝트 | `"de-arsenal[dbt]"` · `"de-arsenal[dlt]"` |
| 도구 하나만 | `pip install pugio` · `de-gladius` · `de-hasta` · `de-aquila` · `de-pilum` · `de-censor` · `de-vigil` · … |

기본 설치는 Spark·Kubernetes·Iceberg·Postgres 드라이버를 끌어오지 않는다
(`packages/arsenal/tests/test_base_install.py`가 확인한다).
`de-arsenal`을 설치하면 `pugio`와 `gladius`도 PATH에 올라온다. `pugio status`와
`arsenal collect status`가 둘 다 된다.
소스에서 쓰려면 clone 후 `uv sync`, 명령 앞에 `uv run`을 붙인다.

## 예제

아래 블록은 모두 이 저장소를 clone한 상태에서 실행된다.

**오프라인으로 수집·변환** ([examples/quickstart](examples/quickstart)):

```bash
cd examples/quickstart
pugio run collect.yaml                 # orders.csv → ./data/orders
gladius compile transform.yaml         # SQL 출력
gladius run transform.yaml             # → ./data/orders_clean
gladius query "SELECT * FROM './data/orders_clean/*.parquet'"
```

**REST API에서 수집** (GitHub 토큰 필요):

```bash
export GITHUB_TOKEN=ghp_...
pugio run examples/github-issues.yaml
pugio status examples/github-issues.yaml --cost --max-age-seconds 86400
```

**cursor API에서 스트리밍** (`[streaming]`):

```bash
python examples/hasta/fake_orders_api.py &
hasta run examples/hasta/orders-stream.yaml      # Ctrl-C는 진행 중 batch를 커밋하고 멈춘다
hasta checkpoint show examples/hasta/orders-stream.yaml
```

**바뀐 레코드를 끝점으로 보내기** (`[dispatch]`):

```bash
python examples/pilum/fake_alerts_api.py &
export ALERTS_URL=http://127.0.0.1:8766/alerts
pilum plan examples/pilum/alerts.yaml            # 무엇이 나갈지만 보여 준다. 보내지 않는다
pilum run examples/pilum/alerts.yaml             # 2건 전송
pilum run examples/pilum/alerts.yaml             # 0건: 바뀐 것이 없다
```

**프로젝트 카탈로그** (`[catalog]`). 한 번 이상 실행한 프로젝트 디렉터리에서:

```bash
aquila scan
aquila search orders
```

Ballista는 Kubernetes 클러스터, 객체 스토리지, Iceberg 카탈로그가 있어야 한다. 준비 방법은
[packages/ballista/README.md](packages/ballista/README.md)에 있다. 한 대에서 먼저 해 보려면
`packages/ballista/lab/lab.sh up`이 kind, MinIO, Iceberg 카탈로그, Spark를 띄우고, `lab.sh run 10`이
TPC-H 6,000만 행을 DuckDB와 Spark에 각각 통과시켜 답을 비교한다([docs/local-lab.ko.md](docs/local-lab.ko.md)).

주기적으로 실행하려면(cron, GitHub Actions, 컨테이너) [examples/deploy](examples/deploy)에서
시작한다.

`arsenal init` 레시피: `csv-cleanup`(CSV 폴더 → dedup·cast), `github-issues`(REST API →
정리된 테이블), `api-to-postgres`(REST API → 검증 → Postgres upsert, `[postgres]` 필요).

## Security model (보안 모델)

데이터가 내 컴퓨터 밖으로 나가는 길은 네 개다. LLM 프롬프트(Augur), 에이전트 미리보기(`arsenal peek`),
에러·로그, Pilum 끝점이다. 넷 모두 `arsenal_core.security`의 결정적 규칙 한 벌을 지나고, 이 규칙이
컬럼마다 이름, 타입, 값 표본으로 `sensitive` / `categorical` / `free_text` / `plain` 중 하나를 정한다.

- `sensitive` 값은 사용자가 쓴 파일이 허락하지 않는 한 이 길로 나가지 않는다. `sensitivity.yaml`이
  컬럼의 분류를 정하고, Pilum 스펙은 민감 컬럼을 `safety.allow_sensitive`에 적어야 보낸다.
- `arsenal peek`은 민감한 칸을 `***`로 보여 준다. Augur는 `categorical` 컬럼의 표본 값만 보낸다.
- `censor audit . --tier standard`가 나갈 수 있는 것을 컬럼 이름과 개수로 보여 준다.
- 분류는 표본을 본다. 평범한 이름의 컬럼에 드물게 섞인 PII는 놓칠 수 있다. `arsenal query`나
  `augur ask` 결과처럼 사용자가 요청한 출력은 가리지 않는다.

경로별로 나가는 것과 막는 것, 분류 규칙, 한계, 다루지 않는 것은
[docs/security-model.ko.md](docs/security-model.ko.md)에 있다.

## 실데이터로 검증한 것

테스트가 전부 통과하는 것으로는 부족했다. 실데이터에서만 드러난 버그 때문에 릴리스가 세 번
필요했다. 이 절은 실제 API와 파일에 무엇을 돌렸고, 무엇이 깨졌고, 무엇이 아직 증명되지 않았는지의
기록이다. 실험 환경은 Linux 4 vCPU, 15 GB RAM이다. 모든 숫자는 실제 실행 결과이고, 재현용 스펙은
[experiments/real-data/](experiments/real-data/README.md), 전체 보고서는
[docs/11-real-data-experiments.md](docs/11-real-data-experiments.md)에 있다.

| | |
|---|---|
| 크래시를 주입한 실행 중 중복·누락으로 끝난 경우 | 4개 실험(1, 2, 4, 5) 중 **0** |
| 실데이터로 찾은 조용한 데이터 손실 버그 (모두 수정) | **5건** (0.5.3에서 2건, 0.6.0에서 3건) |
| 가장 큰 실제 적재 | 955만 행 4.0초, 1,970만 행 변환 5.96초 |
| 운영 DB 테이블을 검토·게시 경로로 | 3,365행. 실제 두 상태 사이에 추가 793, 수정 2,559, 삭제 0 |
| 자동 테스트 | 2,000개 이상. CI가 Linux·macOS·Windows, Python 3.11·3.12에서 실행. 매주와 PR마다 최신 의존성 릴리스(DuckDB 2.x 포함)로도 실행 |

### 이 실험들이 보여 주는 것과 보여 주지 않는 것

- **보여 준 것:** 시도한 모든 시점의 크래시 뒤에, 재실행 결과가 원본과 같은 행이었고 중복이 없었다.
  페이지 번호형·link형 REST 페이지네이션, 대량 적재, 스트림에서 확인했다. 완료된 실행의
  재실행은 1초 미만의 no-op이다.
- **보여 준 것:** 커버리지 89%는 스펙과 실제 API·파일의 의미 사이에 있는 버그를 잡지 못했다. 그래서
  지금 테스트는 사용자가 받는 레시피와 README의 첫 명령을 그대로 실행한다.
- **보여 주지 않은 것:** 실제 네트워크 소스에서의 처리량. 가장 큰 API 실행이 9,554건이다. 정합성의
  증거이지 속도의 증거가 아니다.
- **보여 주지 않은 것:** 시간에 따른 동작. 위 실험은 모두 단발 실행이다. 몇 주 동안 스케줄로 돌린
  적은 없다.

실험 8개의 출력, 실데이터만 찾아낸 버그, sink별 검증 수준은
[docs/real-data.ko.md](docs/real-data.ko.md)에 있다.

## 문서

| | |
|---|---|
| [docs/quickstart.md](docs/quickstart.md) | 명령 4개로 한 바퀴, 세 CLI의 명령, 운영 체크리스트 |
| [docs/tools.md](docs/tools.md) | 도구별 사용 시점과 짧은 시작 방법 |
| [docs/agent-skills.md](docs/agent-skills.md) | 에이전트 스킬: 설치, 스킬별 역할, 실행해 본 범위 |
| [docs/reference/](docs/reference/) | 코드에서 생성한 YAML 필드 전체 |
| [docs/08-limits.md](docs/08-limits.md) | 보장하는 것과 보장하지 않는 것 |
| [docs/exit-codes.md](docs/exit-codes.md) | 모든 CLI의 종료 코드: 0 정상, 1 점검에서 문제 발견, 2 실행 불가 (영어) |
| [docs/security-model.ko.md](docs/security-model.ko.md) | 경로별로 밖으로 나갈 수 있는 것, 컬럼 분류 방법, 한계 |
| [docs/real-data.ko.md](docs/real-data.ko.md) | 실데이터 실험 8개, 거기서 찾은 버그, sink별 검증 수준 |
| [docs/11-real-data-experiments.md](docs/11-real-data-experiments.md) · [experiments/](experiments/real-data/README.md) | 실제 API·데이터(GitHub, GitLab, 공항 CSV, NYC 택시) 실험 결과, 찾은 버그와 확인한 한계 |
| [docs/local-lab.ko.md](docs/local-lab.ko.md) | PC 한 대 랩: kind + MinIO + Iceberg + Spark on Kubernetes로 TPC-H를 돌려 DuckDB와 답·시간 비교 |
| [docs/streaming-lab.ko.md](docs/streaming-lab.ko.md) | 스트리밍 랩: 서울시 피드 → Redpanda → Hasta → Iceberg(로컬 또는 R2) → Spark SQL, fons로 확인, Databricks 적재(선택) |
| [examples/real-world/](examples/real-world/) | GitHub, Notion, Slack, Stripe, 공공데이터포털 수집 스펙과 Cloudflare D1 스냅샷 내보내기 |
| [examples/deploy/](examples/deploy/README.md) | cron, GitHub Actions, 컨테이너로 주기 실행 |
| [CHANGELOG.md](CHANGELOG.md) · [0.9 업그레이드](docs/upgrade-0.9.md) | 변경 내역과 업그레이드 방법 |
| [docs/README.md](docs/README.md) | 설계 문서, 결정 기록, 릴리스 절차 |

레퍼런스와 CHANGELOG는 영어, 가이드와 설계 문서는 한국어다.

## 기여하기

버그 수정, 테스트, 문서 기여를 환영한다.
[`good first issue`](https://github.com/Meerkatia/de-arsenal/labels/good%20first%20issue)부터 시작하고,
개발 환경·검사·리뷰 절차는 [CONTRIBUTING.md](CONTRIBUTING.md)(영어)에 있다. 이슈와 PR은 한국어로
써도 된다. 쓸모가 있었다면 스타를 눌러 주면 다른 사람이 찾는 데 도움이 된다.

## 라이선스

[Apache-2.0](LICENSE)
