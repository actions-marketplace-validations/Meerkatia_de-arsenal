# v1.10.0 마이너 릴리스 절차

`libra publish`가 지난번 게시 뒤로 읽는 테이블이 그대로인 모델을 건너뛰고(`UNCHANGED`), `--jobs N`으로 같은 테이블을
쓰지 않는 모델을 동시에 게시한다(#169, Iceberg를 쓰는 Spark). 내역은 [CHANGELOG](../CHANGELOG.md).

**minor인 이유**: Libra에 새 옵션과 스펙 항목이 더해지고 기존 스펙은 그대로 돈다. 교차 핀을 `>=1.10,<1.11`로 옮긴다.
신규 PyPI 프로젝트 없음. Action의 libra 기본 범위(`>=1.1.0,<2`)는 그대로 둔다.

**올린 뒤 달라 보일 수 있는 것**: 증분이 아닌 모델도 원본이 그대로면 `UNCHANGED`로 나오고 테이블을 다시 쓰지 않는다.
매번 만들려면 `--full`을 주거나 모델에 `skip_unchanged: false`를 적는다. 동시에 게시하는 것은 켜야만 동작한다(기본 1).

**Claude 플러그인 폴더는 그대로 둔다**: `plugins/de-arsenal/`과 생성본 `skills/de-arsenal/`은 디렉터리 잠금 대상이라
이번에도 바꾸지 않는다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.10.0", 산출물 32개.
3. 태그 `v1.10.0` 게시: GitHub 웹 Releases → Draft a new release → 태그 `v1.10.0` 새로 만들기, target `main`
   → Generate release notes → Publish
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.10.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.10.0으로)
   - [ ] `libra publish --help`에 `--jobs`가 있다.

---

# v1.9.0 마이너 릴리스 절차

`libra publish`에 증분 모델이 생겼다. `models.yaml`에 `incremental` 블록을 적으면 새로 들어온 행이 걸친 시간 구간만
다시 만들어 검사한 뒤 합치고, `--verify`로 전체 계산과 비교한다(#167, Iceberg를 쓰는 Spark). `hasta status
--fail-on-alert`가 경보를 종료 코드로 알리고, `arsenal status`가 밀린 메시지를 보며, `dlq_retention_days`가 격리한
메시지의 보관 기간을 정한다(#166). 내역은 [CHANGELOG](../CHANGELOG.md).

**minor인 이유**: Libra와 Hasta에 새 옵션과 스펙 항목이 더해지고 기존 스펙은 그대로 돈다. 교차 핀을 `>=1.9,<1.10`으로
옮긴다. 신규 PyPI 프로젝트 없음. Action의 libra 기본 범위(`>=1.1.0,<2`)는 그대로 둔다.

**올린 뒤 달라 보일 수 있는 것**: `arsenal status`가 Kafka 브로커에 접속하고, 밀린 스트림이 있으면 1로 끝난다
(`--offline`이면 전과 같다). 새 DLQ 파일은 쓴 사용자만 읽을 수 있다(`0600`).

**Claude 플러그인 폴더는 그대로 둔다**: `plugins/de-arsenal/`과 생성본 `skills/de-arsenal/`은 디렉터리 잠금 대상이라
이번에도 바꾸지 않는다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.9.0", 산출물 32개.
3. 태그 `v1.9.0` 게시: GitHub 웹 Releases → Draft a new release → 태그 `v1.9.0` 새로 만들기, target `main`
   → Generate release notes → Publish
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.9.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.9.0으로)
   - [ ] `libra publish --help`에 `--full`과 `--verify`가 있다.
   - [ ] `hasta status --help`에 `--fail-on-alert`가 있다.

---

# v1.8.0 마이너 릴리스 절차

`libra publish`가 SQL 모델을 테이블 옆에 먼저 만들어 지금 테이블과 비교하고, 통과할 때만 테이블을 바꾼다(#163,
`pip install "de-libra[spark]"`, Spark Connect + Iceberg와 DuckDB). `hasta status`가 Kafka에서 밀린 메시지 수를
보이고, `on_bad_message: quarantine`이 깨진 메시지를 DLQ로 빼고 계속 간다(#161). Pugio의 REST·dlt 수집과 Hasta가 첫
레코드에 없던 필드를 조용히 버리던 문제를 고쳤다(#161, #162). 스트리밍 랩의 물가 모델이 API가 반복해 보낸 기록을
한 번만 센다(#164). 내역은 [CHANGELOG](../CHANGELOG.md).

**minor인 이유**: Libra에 새 명령과 선택 의존성(`spark` extra)이, Hasta에 새 옵션과 출력 항목이 더해지고 기존 스펙은
그대로 돈다. 교차 핀을 `>=1.8,<1.9`로 옮긴다. 신규 PyPI 프로젝트 없음. Action의 libra 기본 범위(`>=1.1.0,<2`)는
그대로 둔다.

**올린 뒤 달라 보일 수 있는 것**: 뒤쪽 레코드에만 있던 필드가 이제 적재 대상이 된다. 그 컬럼 없이 만든 DuckDB·Postgres
테이블은 실행이 멈추고 컬럼 이름을 알려 주므로 `ALTER TABLE`로 더한 뒤 다시 돌린다. `hasta status`는 Kafka 소스면
브로커에 접속한다(`--offline`이면 전과 같다).

**Claude 플러그인 폴더는 그대로 둔다**: `plugins/de-arsenal/`과 생성본 `skills/de-arsenal/`은 디렉터리 잠금 대상이라
이번에도 바꾸지 않는다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.8.0", 산출물 32개.
3. 태그 `v1.8.0` 게시: GitHub 웹 Releases → Draft a new release → 태그 `v1.8.0` 새로 만들기, target `main`
   → Generate release notes → Publish
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.8.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.8.0으로)
   - [ ] `pip install "de-libra[spark]"`가 `pyspark-client`를 함께 설치한다.
   - [ ] DuckDB 모델 하나로 `libra publish models.yaml`이 처음에는 게시하고, 결과가 0행이면 막고 종료 코드 1이다.

---

# v1.7.0 마이너 릴리스 절차

Hasta가 Apache Iceberg 테이블에 바로 쓴다(`sink: {type: iceberg}`, `pip install "de-hasta[iceberg]"`). 배치마다
배치 id를 단 스냅샷 하나를 쓰므로 죽은 뒤 다시 돌린 배치가 두 번 붙지 않는다. Libra `--source`가 fons `iceberg`
소스를 받는다(fons 0.7.0 이상). 서울시 공공 데이터 → Redpanda → Hasta → Iceberg(로컬 또는 R2 Data Catalog) →
Spark SQL → fons 확인, Databricks 적재까지 도는 스트리밍 랩이 생겼다(#159, [docs/streaming-lab.md](streaming-lab.md)).
`libra diff --help`가 fons 종류를 모두 보이고 Hasta가 배치 전체가 null인 JSON 필드에서 멈추지 않는다(#158, #159).
내역은 [CHANGELOG](../CHANGELOG.md).

**minor인 이유**: Hasta에 새 싱크 타입과 선택 의존성(`iceberg` extra)이, Libra에 소스 종류가 더해지고 기존 스펙·명령·
출력은 그대로다. 교차 핀을 `>=1.7,<1.8`로 옮긴다. 신규 PyPI 프로젝트 없음. Action의 libra 기본 범위(`>=1.1.0,<2`)는
그대로 둔다.

**fons 먼저**: Libra의 iceberg 소스와 스트리밍 랩은 fons 0.7.0(`iceberg` 종류)이 필요하다. fons v0.7.0을 먼저 게시한다.

**Claude 플러그인 폴더는 그대로 둔다**: `plugins/de-arsenal/`과 생성본 `skills/de-arsenal/`은 디렉터리 잠금 대상이라
이번에도 바꾸지 않는다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.7.0", 산출물 32개.
3. 태그 `v1.7.0` 게시: GitHub 웹 Releases → Draft a new release → 태그 `v1.7.0` 새로 만들기, target `main`
   → Generate release notes → Publish
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.7.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.7.0으로)
   - [ ] `pip install "de-hasta[iceberg]"`가 `pyiceberg`를 함께 설치한다.
   - [ ] `examples/streaming-lab`에서 `./lab.sh all`이 끝까지 돈다(fons 0.7.0 바이너리로).

---

# v1.6.0 마이너 릴리스 절차

Hasta가 Kafka와 Redpanda 토픽을 읽는다(`pip install "de-hasta[kafka]"`). 오프셋은 컨슈머 그룹이 아니라 스트림
체크포인트에 남고, 싱크에 쓴 뒤에만 앞으로 간다. 쓰고 커밋하지 못한 배치는 기록된 오프셋 그대로 다시 읽는다(#155).
Ballista 워커 이미지에 `hadoop-aws`가 들어가 `s3://` Parquet 입력이 Spark에서 돈다. kind + MinIO + Iceberg REST +
Spark on Kubernetes를 한 PC에 띄워 TPC-H로 DuckDB와 Spark 결과를 맞춰 보는 로컬 실습이 생겼다(#154,
[docs/local-lab.md](local-lab.md)). 내역은 [CHANGELOG](../CHANGELOG.md).

**minor인 이유**: Hasta에 새 소스 타입과 선택 의존성(`kafka` extra)이 더해지고 기존 스펙·명령·출력은 그대로다.
패키지를 함께 올리는 규칙에 따라 교차 핀을 `>=1.6,<1.7`로 옮긴다. 신규 PyPI 프로젝트 없음. Action의 libra 기본
범위(`>=1.1.0,<2`)는 그대로 둔다.

**Claude 플러그인 폴더는 그대로 둔다**: `plugins/de-arsenal/`과 생성본 `skills/de-arsenal/`은 디렉터리 잠금
(`scripts/directory-plugin.sha256`) 대상이라 1.5.2 표기와 "Kafka 없음" 문구를 이번에 바꾸지 않는다. 바꾸면 새 디렉터리
버전이 되어 심사를 다시 받는다. 다음 디렉터리 버전을 낼 때 함께 고친다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.6.0", 산출물 32개.
3. 태그 `v1.6.0` 게시: GitHub 웹 Releases → Draft a new release → 태그 `v1.6.0` 새로 만들기, target `main`
   → Generate release notes → Publish
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.6.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.6.0으로)
   - [ ] `pip install "de-hasta[kafka]"`가 `confluent-kafka`를 함께 설치한다.
   - [ ] `examples/hasta/kafka-orders.yaml`이 Redpanda 토픽을 끝까지 읽고, 다시 돌리면 새 행 없이 끝난다.

---

# v1.5.2 패치 릴리스 절차

저장소를 GitHub 조직 Meerkatia로 옮긴 뒤 처음 하는 릴리스다. 16개 패키지의 PyPI 링크(Homepage, Repository,
Documentation, Changelog)와 README, Libra 보고서 하단 링크, 에러 안내 문구가 `KooEric/...`에서
`Meerkatia/...`로 바뀐다(#145). 명령·옵션·출력 형식은 그대로다. 내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 동작이 바뀌지 않는다. 교차 핀(`>=1.5,<1.6`)은 그대로 두고 16개 패키지 버전만 1.5.2로 올린다.
신규 PyPI 프로젝트 없음.

0. **먼저 PyPI Trusted Publisher 추가 (16개 모두)**. 저장소 소유자가 바뀌어 기존 publisher(`KooEric/de-arsenal`)로는
   업로드가 거부된다. PyPI는 OIDC 토큰의 `repository_owner`와 `repository_owner_id`를 함께 확인한다.
   각 프로젝트의 `https://pypi.org/manage/project/<name>/settings/publishing/` → GitHub 탭에
   Owner `Meerkatia`, Repository name `de-arsenal`, Workflow name `release.yml`, Environment name `pypi` → Add.
   기존 KooEric publisher는 1.5.2가 올라간 뒤 지워도 된다.
1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.5.2", 산출물 32개.
3. 태그 `v1.5.2` 게시: GitHub 웹 Releases → Draft a new release → 태그 `v1.5.2` 새로 만들기, target `main`
   → Generate release notes → Publish
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.5.2/json`이 모두 `200`.
   `publish` 잡이 `invalid-publisher`로 실패하면 0번이 빠진 패키지가 있다. 추가 후 실패한 잡만 다시 실행한다.
5. 수동 점검
   - [ ] https://pypi.org/project/de-arsenal/ 왼쪽 Project links가 `github.com/Meerkatia/de-arsenal`을 가리킨다.

---

# v1.5.0 마이너 릴리스 절차

Libra가 SQLite 엔진(`--engine sqlite --database FILE`)으로 두 쿼리를 SQLite 안에서 읽기 전용으로 실행한다. SQLite나
Cloudflare D1용 SQL(`julianday()`, `date(x, '-7 days')`)을 그대로 비교할 수 있다. `--key` 없이 비교하면 합계가 바뀐
컬럼을 줄마다 보여 준다(#133). Dataset 미리보기가 반복 키 충돌을 설명한다(#114). 내역은 [CHANGELOG](../CHANGELOG.md).

**minor인 이유**: libra에 엔진 선택지와 출력 줄이 더해지고 기존 것은 그대로다. 패키지를 함께 올리는 규칙에 따라 교차 핀을
`>=1.5,<1.6`으로 옮긴다. 신규 PyPI 프로젝트 없음. Action의 libra 기본 범위(`>=1.1.0,<2`)가 이미 1.5.0을 받으므로 그대로 둔다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.5.0", 산출물 32개.
3. 태그 `v1.5.0` 게시: GitHub 웹 Releases → Draft a new release → 태그 `v1.5.0` 새로 만들기, target `main`
   → Generate release notes → Publish
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.5.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.5.0으로)
   - [ ] `libra diff --engine sqlite --database app.sqlite`가 `date(x, '-7 days')`가 든 SQL을 비교한다.
   - [ ] `--key` 없이 비교하면 바뀐 합계가 컬럼별로 나온다.

---

# v1.4.0 마이너 릴리스 절차

Libra가 `CREATE TABLE|VIEW ... AS SELECT`, `INSERT INTO ... SELECT` 형태의 모델 파일을 비교하고(안의 쿼리만 실행),
arche 실행 결과가 있으면 같은 컬럼을 읽지만 내용이 바뀐 필터·조인 조건을 `changed`(이전 -> 이후)로 짚는다. 합계
옆에 증감을 보여 준다(#130). 에이전트 벤치마크 결과를 README에 적었다(#131). 내역은 [CHANGELOG](../CHANGELOG.md).

**minor인 이유**: libra에 받아들이는 입력과 출력 항목이 더해지고 기존 것은 그대로다. 패키지를 함께 올리는 규칙에
따라 교차 핀을 `>=1.4,<1.5`로 옮긴다. 신규 PyPI 프로젝트 없음. Action의 libra 기본 범위(`>=1.1.0,<2`)가 이미
1.4.0을 받으므로 그대로 둔다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.4.0", 산출물 32개.
3. 태그 `v1.4.0` 게시: GitHub 웹 Releases → Draft a new release → 태그 `v1.4.0` 새로 만들기, target `main`
   → Generate release notes → Publish
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.4.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.4.0으로)
   - [ ] `CREATE TABLE x AS SELECT ...` 모델 파일로 `libra diff --git HEAD~1`이 돈다.
   - [ ] `--arche/--arche-base`를 주면 바뀐 필터가 `changed:`로 나온다(arche 1.7.0 이상 실행 결과).

---

# v1.3.0 마이너 릴리스 절차

Augur가 Cloudflare Workers AI 모델을 게이트웨이로 부른다(`--provider workers-ai`, #126). `augur eval`·`ask`가
게이트웨이를 거치는지(`route=gateway:<name>`/`direct`) 보여 주고, scorecard가 아주 싼 실행의 비용도 읽을 수 있게
소수 자리를 늘린다(#125). `libra diff --source`가 fons의 Snowflake·Spark 소스를 fons 바이너리(`fons pull`)를 거쳐
읽는다(#127, Windows 테스트 수정 #128). 내역은 [CHANGELOG](../CHANGELOG.md).

**minor인 이유**: 새 provider 값과 출력 항목이 더해지고 기존 것은 그대로다. 교차 핀을 `>=1.3,<1.4`로 옮긴다.
신규 PyPI 프로젝트 없음. libra는 바뀌었지만 새 기능은 opt-in(`--source`)이고 Action의 libra 기본 범위(`>=1.1.0,<2`)가
이미 1.3.0을 받으므로 그대로 둔다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.3.0", 산출물 32개.
3. 태그 `v1.3.0` 게시: GitHub 웹 Releases → Draft a new release → 태그 `v1.3.0` 새로 만들기, target `main`
   → Generate release notes → Publish
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.3.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.3.0으로)
   - [ ] `augur eval --help`의 provider 설명에 `workers-ai`가 있다.
   - [ ] 게이트웨이를 켠 `augur eval` 첫 줄에 `route=gateway:<name>`가 나온다.
   - [ ] fons에 등록한 snowflake 소스로 `libra diff --source <name> ...`가 fons 바이너리를 거쳐 돈다(fons가 PATH에 있을 때).

---

# v1.2.0 마이너 릴리스 절차

Augur가 Cloudflare AI Gateway를 거칠 수 있고(#122, 켜야만 동작), `augur scorecard`가 eval 한 번을 정확도·안전·
비용·신뢰성으로, `--libra`를 주면 Libra 검증까지 다섯 축으로 묶는다(#123). 정책(allow/deny/mask)이 걸린 fons
소스는 정책을 우회해 읽지 않고 거부한다(#121). 내역은 [CHANGELOG](../CHANGELOG.md).

**minor인 이유**: 새 명령(`augur scorecard`)·옵션(`--gateway`)·eval Parquet 컬럼(`gateway_log_ids`,
`answerable`)이 더해지고 기존 것은 그대로다. arsenal-core의 `arsenal_core.fons`가 바뀌어 다른 패키지가 그것에
기대므로 교차 핀을 `>=1.2,<1.3`으로 옮긴다. 신규 PyPI 프로젝트 없음. libra는 바뀌지 않아 Action의 libra 기본
버전(`>=1.1.0,<2`)은 그대로 둔다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.2.0", 산출물 32개.
3. 태그 `v1.2.0` 게시: GitHub 웹 Releases → Draft a new release → 태그 `v1.2.0` 새로 만들기, target `main`
   → Generate release notes → Publish (`gh release create v1.2.0 --target <머지 커밋 SHA> --title v1.2.0
   --generate-notes`와 같다)
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.2.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.2.0으로)
   - [ ] `augur scorecard --help`에 `--libra`, `--fons-audit`, `--gateway-logs`가 있다.
   - [ ] `AUGUR_AI_GATEWAY` 없이 `augur ask`가 전처럼 공급자에 직접 호출한다.
   - [ ] (Cloudflare 계정이 준비되면) `AUGUR_AI_GATEWAY`·`CF_AIG_TOKEN`을 켜고 `augur eval` 후
         `augur scorecard`가 `sources=eval+gateway`와 비용을 보여준다.

---

# v1.1.0 마이너 릴리스 절차

[fons](https://github.com/Meerkatia/fons)에 등록한 소스를 이름으로 쓴다(#118, #119): pugio `from:`, `libra diff
--source`, `arsenal dataset --postgres-source`, Redshift sink·`pugio transfer`의 `from:`. libra는 Redshift·
Trino·Presto 안에서 비교하고 새 extras `de-libra[redshift]`, `[trino]`, `[presto]`가 생긴다. 내역은
[CHANGELOG](../CHANGELOG.md).

**minor인 이유**: 새 옵션·스펙 필드·extras가 더해지고 기존 것은 그대로다. arsenal-core에 새 모듈
(`arsenal_core.fons`)이 생겨 다른 패키지가 그것을 쓰므로 교차 핀을 `>=1.1,<1.2`로 옮긴다. 신규 PyPI 프로젝트 없음.
Action의 libra 기본 버전은 `>=1.1.0,<2`.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.1.0", 산출물 32개.
3. 태그 `v1.1.0` 게시: `gh release create v1.1.0 --target <머지 커밋 SHA> --title v1.1.0 --generate-notes`
   (웹이면 Releases → Draft a new release → 태그 `v1.1.0` 새로 만들기, target `main` → Publish)
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.1.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.1.0으로)
   - [ ] `libra diff --help`에 `--source`가 있다.
   - [ ] fons SQLite 소스로 `pugio run`의 `source: {type: database, from: <name>}`이 동작한다.

---

# v1.0.3 패치 릴리스 절차

Claude 플러그인 디렉터리 제출 준비(#99). 비인증 조직은 Markdown·JSON·이미지만 올릴 수 있어서 `guides.toml`을
`scripts/`로 옮기고, ingest 가이드가 쓰던 프로파일러 스크립트를 `pugio profile` 명령으로 바꿨다. 플러그인 아이콘
추가. 내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 새 명령(`pugio profile`)만 더해지고 기존 명령·옵션·스펙 필드·종료 코드·저장 형식·상태 파일은
그대로다. 교차 핀 `>=1.0,<1.1` 유지, 신규 PyPI 프로젝트 없음. Action의 libra 기본 버전(`>=1.0.2,<2`)은 libra가
바뀌지 않아 그대로 둔다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.0.3", 산출물 32개.
3. 태그 `v1.0.3` 게시: `gh release create v1.0.3 --target <머지 커밋 SHA> --title v1.0.3 --generate-notes`
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.0.3/json`이 모두 `200`.
5. 수동 점검
   - [ ] PyPI에서 설치한 `pugio profile <cp949 세미콜론 CSV>`가 인코딩·구분자를 말하고 종료 코드 1이다.
   - [ ] Claude 플러그인 디렉터리(claude.ai/directory/manage)에서 태그 `v1.0.3`으로 검증하면 차단 항목이 없다.
         제출은 저장소 소유자가 한다.

---

# v1.0.2 패치 릴리스 절차

libra를 PR에서 바로 쓰는 GitHub Action(저장소 루트 `action.yml`, #96)이 처음 들어가고, libra의 Markdown·HTML
리포트가 libra로 가는 링크로 끝난다. README 빠른 시작에 Claude Code 플러그인 설치를 올렸다(#95). 내역은
[CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 명령·옵션·스펙 필드·종료 코드·저장 형식·상태 파일이 바뀌지 않는다. libra의 Markdown·HTML
출력에 출처 줄 하나가 붙을 뿐이고, 텍스트·JSON 출력은 1.0.1과 같다. libra는 experimental이다. Action은
패키지가 아니라 저장소에 들어 있다. 교차 핀 `>=1.0,<1.1` 유지, 신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.0.2", 산출물 32개.
3. 태그 `v1.0.2` 게시: `gh release create v1.0.2 --target <머지 커밋 SHA> --title v1.0.2 --generate-notes`
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.0.2/json`이 모두 `200`.
5. 수동 점검
   - [ ] PyPI에서 설치한 `libra --version`이 `de-libra 1.0.2`이고, `--format markdown` 출력 마지막 줄이
         `Measured by [libra](...)`이다.
   - [ ] 다른 저장소의 PR에서 `uses: Meerkatia/de-arsenal@v1.0.2`가 댓글을 단다.
6. GitHub Marketplace 등록 (저장소 소유자, 선택): 저장소의 `action.yml` 배너 → **Draft a release**가 아니라
   기존 `v1.0.2` 릴리스 편집 → **Publish this Action to the GitHub Marketplace** 체크. 처음이면 Marketplace
   Developer Agreement 수락과 2FA가 필요하다. 카테고리는 Code quality / Continuous integration.

---

# v1.0.1 패치 릴리스 절차

CLI 안에서 다음 단계를 안내한다(#93): `arsenal guide`, 터미널에서만 나오는 `hint:` 줄, 값 자동완성, 레시피 오타
제안. README 설치·사용 안내 보강(#91, #92). 내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 명령·옵션·스펙 필드·종료 코드·저장 형식·상태 파일이 바뀌지 않는다. 새 명령(`arsenal guide`)과
stderr 힌트만 더해지고, 힌트는 stderr가 터미널일 때만 나와 스크립트·에이전트 출력은 1.0.0과 같다. 교차 핀
`>=1.0,<1.1` 유지, 신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 1.0.0 절차의 2번과 같다. 기대값은 "16 packages at v1.0.1", 산출물 32개.
3. 태그 `v1.0.1` 게시: `gh release create v1.0.1 --target <머지 커밋 SHA> --title v1.0.1 --generate-notes`
   (`de-libra`는 1.0.0에서 PyPI 프로젝트가 생겼으므로 태그 한 번으로 16개가 모두 올라간다)
4. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.0.1/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 1.0.1로)
   - [ ] `arsenal --version`의 첫 줄이 `de-arsenal 1.0.1`이다.
   - [ ] 빈 폴더에서 `arsenal guide`가 `arsenal init csv-cleanup`을 안내한다.

---

# v1.0.0 릴리스 절차

첫 안정 버전. 16번째 패키지 **Libra**(`de-libra`, experimental)가 처음 배포되고, 모든 도구의 종료 코드가
0/1/2로 통일된다(#84). 내역은 [CHANGELOG](../CHANGELOG.md), 사용자 절차는 [upgrade-1.0.md](upgrade-1.0.md).

**major인 이유**: 종료 코드가 호환되지 않게 바뀌었고(1 → 2), 1.0부터 SemVer 안정성 약속을 시작한다. 교차 핀을
`>=1.0,<1.1`로 옮긴다. 상태 DB는 바뀌지 않고 마이그레이션도 없다.

**순서를 지켜야 하는 이유**: `main`에는 이미 `de-libra`가 들어 있어서 태그를 push하면 `release.yml`이 16개를
모두 올리려 한다. `de-libra`는 PyPI에 프로젝트가 없으므로, pending publisher 등록(4번)과 수동 최초 게시(5번)를
태그보다 먼저 한다. 그 전에 태그를 push하면 게시가 중간에 실패한다.

## 절차

1. 이 PR CI green → `main` 머지
2. `main`에서 검증

   ```bash
   uv sync
   uv run python scripts/check_release_metadata.py   # "16 packages at v1.0.0"
   uv run ruff check . && uv run ruff format --check .
   uv run pyright
   uv run python scripts/gen_schema_docs.py --check
   uv run python scripts/build_skill.py --check      # "ok: 12 guides"
   uv run pytest
   uv build --all-packages && ls dist/ | wc -l       # sdist + wheel × 16 = 32
   ```

3. 수동 점검
   - [ ] `libra diff --before a.sql --after b.sql --key id --database w.duckdb`가 DuckDB에서 리포트를 낸다.
   - [ ] CHANGELOG `## [1.0.0]`의 날짜 (PR에서 2026-12-04로 기입. 태그가 다른 날이면 고친다).
4. PyPI 준비 — 신규 배포명 1개 (계정 소유자). PyPI **Publishing → Pending publishers**에 등록한다.

   | 필드 | 값 |
   |---|---|
   | PyPI project name | `de-libra` |
   | Owner / Repository | `Meerkatia` / `de-arsenal` |
   | Workflow name | `release.yml` |
   | Environment name | `pypi` |

5. 검증 전용 실행 → `de-libra` 최초 게시 → 태그

   ```bash
   gh workflow run release.yml -f version=1.0.0 -f publish_package=none
   gh workflow run release.yml -f version=1.0.0 -f publish_package=de-libra
   gh release create v1.0.0 --target <머지 커밋 SHA> --title v1.0.0 --generate-notes
   ```

6. 게시 확인: 16개 패키지의 `https://pypi.org/pypi/<name>/1.0.0/json`이 모두 `200`.
7. PyPI에서 설치한 1.0.0으로 `arsenal --version` 첫 줄이 `de-arsenal 1.0.0`, `libra --version`이
   `de-libra 1.0.0`이다.

---

# v0.9.3 패치 릴리스 절차

Augur 평가기가 시간대 없는 자정 `TIMESTAMP`와 같은 날짜의 `DATE`를 같은 값으로 채점한다(#80). 이전에는
`date_trunc('month', ...)::DATE`로 답한 정답이 `WRONG_RESULT`였다. 내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 명령·옵션·스펙 필드·저장 형식·상태 파일이 바뀌지 않고 마이그레이션도 없다. 바뀌는 것은 eval
채점 결과뿐이고, 해당 케이스를 맞힌 실행의 점수만 오른다. 교차 핀 `>=0.9,<0.10` 유지, 신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.8.0 절차의 2번과 같다(vigil 휠 점검 포함). 기대값은 "15 packages at v0.9.3",
   산출물 30개, `uv run python scripts/build_skill.py --check`가 `ok: 11 guides`.
3. 태그 `v0.9.3` 게시: `gh release create v0.9.3 --target <머지 커밋 SHA> --title v0.9.3 --generate-notes`
4. 게시 확인: 15개 패키지의 `https://pypi.org/pypi/<name>/0.9.3/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 0.9.3으로)
   - [ ] `arsenal --version`의 첫 줄이 `de-arsenal 0.9.3`이다.
   - [ ] CHANGELOG `## [0.9.3]`의 날짜 (PR에서 2026-12-04로 기입. 태그가 다른 날이면 고친다).

---

# v0.9.2 패치 릴리스 절차

Augur의 OpenAI provider가 `temperature: 0`을 400으로 거부하는 추론 모델(gpt-6 계열 등)에서 temperature를 빼고
한 번 다시 보내고, 그 모델을 프로세스 동안 기억한다(#78). 내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 명령·옵션·스펙 필드·저장 형식·상태 파일이 바뀌지 않고 마이그레이션도 없다. `temperature: 0`을 받는
모델(`gpt-4o-mini` 등)의 요청 본문은 0.9.1과 같다. 교차 핀 `>=0.9,<0.10` 유지, 신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.8.0 절차의 2번과 같다(vigil 휠 점검 포함). 기대값은 "15 packages at v0.9.2",
   산출물 30개, `uv run python scripts/build_skill.py --check`가 `ok: 11 guides`.
3. 태그 `v0.9.2` 게시: `gh release create v0.9.2 --target <머지 커밋 SHA> --title v0.9.2 --generate-notes`
4. 게시 확인: 15개 패키지의 `https://pypi.org/pypi/<name>/0.9.2/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 0.9.2로)
   - [ ] `arsenal --version`의 첫 줄이 `de-arsenal 0.9.2`이다.
   - [ ] OpenAI 키가 있으면 `augur ask "<질문>" --provider openai --model gpt-6-luna`가 400 없이 답한다
         (없으면 건너뛰고 기록).
   - [ ] CHANGELOG `## [0.9.2]`의 날짜 (PR에서 2026-12-04로 기입. 태그가 다른 날이면 고친다).

---

# v0.9.1 패치 릴리스 절차

0.9.0의 후속(#76). Censor의 프롬프트 인젝션 검사가 민감 컬럼도 읽고, Augur 검색이 여러 단어 표본값을 맞추고 표본
상한이 5 → 20개가 되며, 작은 조회 테이블(50행 이하)의 짧은 라벨 컬럼(`*_name`, `title`, `category` …)이 기본
`categorical`이 된다. 0.9.0 정확도 수치를 바로잡았다. 내역은 [CHANGELOG](../CHANGELOG.md), 측정 기록은
[plans/2026-12-03-augur-eval-rerun.md](plans/2026-12-03-augur-eval-rerun.md).

**patch인 이유**: 명령·옵션·스펙 필드·저장 형식·상태 파일의 뜻이 바뀌지 않고 상태 마이그레이션도 없다. 교차 핀
`>=0.9,<0.10` 유지, 신규 PyPI 프로젝트 없음. 다만 라벨 컬럼 분류는 LLM 프롬프트로 나가는 값을 넓히는 기본값 변화다.
`pilum run`의 차단 여부(민감 판정)는 바뀌지 않는다(라벨 규칙은 민감 판정 뒤에 돈다).

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.8.0 절차의 2번과 같다(vigil 휠 점검 포함). 기대값은 "15 packages at v0.9.1",
   산출물 30개, `uv run python scripts/build_skill.py --check`가 `ok: 11 guides`,
   `unzip -l dist/arsenal_core-0.9.1-py3-none-any.whl | grep security/patterns.yaml`.
3. 태그 `v0.9.1` 게시: `gh release create v0.9.1 --target <머지 커밋 SHA> --title v0.9.1 --generate-notes`
4. 게시 확인: 15개 패키지의 `https://pypi.org/pypi/<name>/0.9.1/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 0.9.1로)
   - [ ] `arsenal --version`의 첫 줄이 `de-arsenal 0.9.1`이다.
   - [ ] `python packages/augur/eval/make_fixture.py ./data` 뒤 `arsenal peek './data/products/*.parquet'`에서
         `product_name`이 `categorical`, `arsenal peek './data/customers/*.parquet'`에서 `name`이 `sensitive`(`***`)다.
   - [ ] 프로젝트의 `memo` 컬럼에 주입 문구 한 줄과 휴대폰 번호 한 줄을 넣고 `censor audit . --tier standard`를
         돌리면 `security.injection:memo`가 경고로 나온다(0.9.0에서는 빠졌다).
   - [ ] `augur index` 뒤 `catalog.json`의 `products.product_name` 표본이 7개다. 모델 키가 있으면
         `augur ask "How many orders for cloud credits?"`가 `products`를 JOIN한다(없으면 건너뛰고 기록).
   - [ ] CHANGELOG `## [0.9.1]`의 날짜 (PR에서 2026-12-03으로 기입. 태그가 다른 날이면 고친다).

---

# v0.9.0 릴리스 절차

데이터 유출 경계가 들어간다. LLM 프롬프트(Augur), 에이전트 미리보기(새 `arsenal peek`), 에러·로그,
Pilum 끝점이 `arsenal_core.security`의 같은 규칙을 지나고, Censor가 무엇이 나갈 수 있는지 보여 주며,
Vigil이 clawscan GuardEvent를 읽는다. 내역은 [CHANGELOG](../CHANGELOG.md), 사용자 절차는
[upgrade-0.9.md](upgrade-0.9.md), 설계는
[plans/2026-12-02-data-egress-boundary-design.md](plans/2026-12-02-data-egress-boundary-design.md),
결정은 [PL-ADR-6](adr/PL-ADR-6-sensitive-columns.md).

**minor인 이유**: `pilum run`이 `safety.allow_sensitive`에 없는 민감 컬럼을 보내는 스펙을 거부한다. 0.8에서
보내던 스펙이 멈출 수 있는 호환되지 않는 동작 변화다. 그래서 교차 핀을 `>=0.9,<0.10`으로 옮긴다. 그 밖의
명령·옵션·스펙 필드는 추가만 있고, 상태 파일과 DB(StateStore v3, `aquila.db` v4, Pilum 원장)는 그대로이며
마이그레이션도 없다. `catalog.json`에 `overrides_digest`가 붙지만 0.8 Augur도 읽는다. 신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.8.0 절차의 2번과 같다(vigil 휠 점검 포함). 기대값은 "15 packages at v0.9.0",
   산출물 30개, `uv run python scripts/build_skill.py --check`가 `ok: 11 guides`. 추가로
   `unzip -l dist/arsenal_core-0.9.0-py3-none-any.whl | grep security/patterns.yaml`(없으면 모든 가리기가
   설치 환경에서 실패한다)와 `unzip -l dist/de_vigil-0.9.0-py3-none-any.whl | grep clawscan`(시작용 룰).
3. 태그 `v0.9.0` 게시: `gh release create v0.9.0 --target <머지 커밋 SHA> --title v0.9.0 --generate-notes`
4. 게시 확인: 15개 패키지의 `https://pypi.org/pypi/<name>/0.9.0/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 0.9.0으로)
   - [ ] `arsenal --version`의 첫 줄이 `de-arsenal 0.9.0`이다.
   - [ ] `arsenal init csv-cleanup` → `arsenal run` 뒤 `arsenal peek './data/clean/*.parquet'`가 표를
         출력하고, 이메일 컬럼을 하나 더한 Parquet에서는 그 칸이 `***`이다.
   - [ ] `examples/pilum`의 가짜 API로 `body` 없는 스펙에 `email` 컬럼을 넣으면 `pilum plan`은 경고하고 종료
         코드 0, `pilum run`은 컬럼 이름만 적힌 오류로 종료 코드 1이며 요청이 가지 않는다.
         `safety.allow_sensitive: [email]`을 더하면 보낸다.
   - [ ] 같은 디렉터리에서 `censor audit . --tier standard --dispatch <그 스펙>`의 security 항목에
         `security.dispatch`와 민감 컬럼이 이름으로만 나온다.
   - [ ] `augur index`를 0.8 카탈로그 위에 다시 돌리기 전 `augur ask`가 "predates" 경고를 한 번 내고, 다시
         색인한 뒤에는 경고가 없다(모델 서버 필요. 없으면 건너뛰고 기록).
   - [ ] CHANGELOG `## [0.9.0]`의 날짜 (태그 날짜에 맞춰 2026-12-03으로 고침).

---

# v0.8.2 패치 릴리스 절차

`arsenal status`가 transform의 신선도를 보고하고(#70), 모든 CLI에 `--version`이 생기고(#71), 로컬 모델
에이전트가 가이드를 따라 하다 걸린 두 곳(Parquet 입력, 두 번째 실행 기준)을 가이드에서 고쳤다(#69). 내역은
[CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 기존 명령·옵션·스펙 필드·저장 형식·상태 파일의 뜻이 바뀌지 않는다. `arsenal status`의
`transforms` 키, `--max-age-seconds`, 각 CLI의 `--version`은 추가다. `arsenal run`이
`.arsenal/transform_runs.json`을 새로 쓰지만 기존 상태 파일은 그대로이고 상태 마이그레이션은 없다. 교차 핀
`>=0.8,<0.9` 유지, 신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.8.0 절차의 2번과 같다(vigil 휠 점검 포함). 기대값은 "15 packages at v0.8.2",
   산출물 30개, `uv run python scripts/build_skill.py --check`가 `ok: 11 guides`.
3. 태그 `v0.8.2` 게시: `gh release create v0.8.2 --target <머지 커밋 SHA> --title v0.8.2 --generate-notes`
4. 게시 확인: 15개 패키지의 `https://pypi.org/pypi/<name>/0.8.2/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 0.8.2로)
   - [ ] `arsenal --version`의 첫 줄이 `de-arsenal 0.8.2`이고 종료 코드 0이다. `pugio --version`,
         `censor --version`도 같은 형식이다.
   - [ ] `transforms:`만 있는 프로젝트에서 `arsenal run` 뒤 `arsenal status`가 `transforms`에 출력·행 수·마지막
         성공을 보이고, `--max-age-seconds 1`을 주면 종료 코드 1이다.
   - [ ] CHANGELOG `## [0.8.2]`의 날짜 (PR에서 2026-12-01로 기입. 태그가 다른 날이면 고친다).

---

# v0.8.1 패치 릴리스 절차

Augur에 `--provider local`(키 없는 OpenAI 호환 로컬 서버)이 들어가고, 에이전트 가이드가 모든 단계와 모든
에이전트 표면(Agent Skill ZIP, `AGENTS.md`, Cursor 규칙)으로 나간다. 내역은 [CHANGELOG](../CHANGELOG.md),
설계는 [plans/2026-12-01-agent-guide-layer-design.md](plans/2026-12-01-agent-guide-layer-design.md).

**patch인 이유**: 기존 명령·옵션·스펙 필드·저장 형식·상태 파일이 바뀌지 않고 상태 마이그레이션도 없다.
`--provider`에 값 하나가 늘었고 `--provider openai`의 요청 본문은 그대로다. 교차 핀 `>=0.8,<0.9` 유지,
신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.8.0 절차의 2번과 같다(vigil 휠 점검 포함). 기대값은 "15 packages at v0.8.1",
   산출물 30개. 추가로 `uv run python scripts/build_skill.py --check`가 `ok: 11 guides`.
3. 태그 `v0.8.1` 게시: `gh release create v0.8.1 --target <머지 커밋 SHA> --title v0.8.1 --generate-notes`
4. 게시 확인: 15개 패키지의 `https://pypi.org/pypi/<name>/0.8.1/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 0.8.1로)
   - [ ] 로컬 서버(rapid-mlx 등)를 띄우고 `augur index` → `augur ask "<질문>" --provider local --model <모델-id>`가
         키 없이 답하고, `augur report`의 provider 열에 `local:<모델-id>`가 남는다.
   - [ ] `python3 scripts/build_skill.py`가 `dist/de-arsenal.zip`과 `dist/agents/`(AGENTS.md,
         `.agents/skills/de-arsenal/`, `.cursor/rules/`)를 만든다. Cursor에서 `dist/agents/`를 복사한 프로젝트를
         열어 `de-arsenal.mdc`가 항상 적용되는지 본다(아직 Cursor에서 확인한 적 없음).
   - [ ] CHANGELOG `## [0.8.1]`의 날짜 (PR에서 2026-12-01로 기입. 태그가 다른 날이면 고친다).

---

# v0.8.0 릴리스 절차

15번째 패키지 **Vigil**(`de-vigil`, experimental)이 처음 배포된다. 정규화된 보안 로그에 탐지 룰을 실행하고
룰이 없는 ATT&CK 기법을 알려 주는 도구이고, 레시피 `cloudtrail-detect`가 함께 들어간다(#64). 내역은
[CHANGELOG](../CHANGELOG.md), 사용자 절차는 [upgrade-0.8.md](upgrade-0.8.md).

**minor인 이유**: 새 PyPI 프로젝트가 들어가고 교차 핀을 `>=0.8,<0.9`로 옮긴다. 기존 명령·옵션·스펙
필드·저장 형식·상태 파일은 바뀌지 않고 상태 마이그레이션도 없다(StateStore v3, `aquila.db` v4 그대로).

**순서를 지켜야 하는 이유**: `main`에는 이미 `de-vigil`이 들어 있어서 태그를 push하면 `release.yml`이
15개를 모두 올리려 한다. `de-vigil`은 PyPI에 프로젝트가 없으므로, pending publisher 등록(4번)과 수동
최초 게시(5번)를 태그보다 먼저 한다. 그 전에 태그를 push하면 게시가 중간에 실패한다.

## 확정 정책

- 배포 패키지 15개를 v0.8.0으로 동기화한다: `arsenal-core`, `de-arsenal`, `pugio`, `de-gladius`,
  `de-scorpio`, `de-scutum`, `de-onager`, `spatha`, `de-augur`, `de-hasta`, `de-ballista`, `de-aquila`,
  `de-pilum`, `de-censor`, **`de-vigil`** (굵은 것은 PyPI 첫 게시).
- `de-arsenal`은 `de-vigil`에 의존하지 않는다. `de-vigil`은 `arsenal-core`에만 의존한다. 레시피
  `cloudtrail-detect`는 파일만 만든다.
- 상태 표기: Vigil은 **experimental**. 나머지는 0.7과 같다.

## 절차

1. 이 PR CI green → `main` 머지
2. `main`에서 검증

   ```bash
   uv sync
   uv run python scripts/check_release_metadata.py   # "15 packages at v0.8.0"
   uv run ruff check . && uv run ruff format --check .
   uv run pyright
   uv run python scripts/gen_schema_docs.py --check
   uv run pytest
   uv build --all-packages && ls dist/ | wc -l       # sdist + wheel × 15 = 30
   unzip -l dist/de_vigil-0.8.0-py3-none-any.whl | grep cloudtrail-techniques.yaml
   ```

   마지막 줄은 기준 기법 목록이 휠에 들어 있는지 본다. 없으면 `vigil coverage`가 설치 환경에서 실패한다.

3. 수동 점검
   - [ ] 새 디렉터리에서 `arsenal init cloudtrail-detect` → `arsenal run` → `vigil test`가 룰 5개를 모두
         통과시키고 종료 코드 0으로 끝난다.
   - [ ] 같은 디렉터리에서 `vigil run --events data/events --out data/alerts`가 새 alert 6건을 내고, 한 번
         더 실행하면 0건이다.
   - [ ] `vigil coverage --events data/events`가 룰이 없는 기법 목록을 출력한다.
   - [ ] CHANGELOG `## [0.8.0]`의 날짜 (PR에서 2026-11-30으로 기입. 태그가 다른 날이면 고친다).
4. PyPI 준비 — 신규 배포명 1개 (계정 소유자). PyPI **Publishing → Pending publishers**에 등록한다.

   | 필드 | 값 |
   |---|---|
   | PyPI project name | `de-vigil` |
   | Owner / Repository | `Meerkatia` / `de-arsenal` |
   | Workflow name | `release.yml` |
   | Environment name | `pypi` |

5. 검증 전용 실행 → `de-vigil` 최초 게시 → 태그

   ```bash
   gh workflow run release.yml -f version=0.8.0 -f publish_package=none
   gh workflow run release.yml -f version=0.8.0 -f publish_package=de-vigil
   gh release create v0.8.0 --target main --title v0.8.0 --generate-notes
   ```

   각 실행이 성공한 것을 확인한 뒤 다음 줄로 넘어간다. 태그 실행이 나머지 14개를 게시하고, 먼저 게시된
   `de-vigil`은 `skip-existing`으로 건너뛴다.

6. 게시 확인 — 15개 모두 `200`, 새 환경 설치

   ```bash
   for p in arsenal-core de-arsenal pugio de-gladius de-scorpio de-scutum de-onager spatha \
            de-augur de-hasta de-ballista de-aquila de-pilum de-censor de-vigil; do
     curl -s -o /dev/null -w "$p %{http_code}\n" "https://pypi.org/pypi/$p/0.8.0/json"
   done
   uv tool install --force de-arsenal==0.8.0
   uv tool install --force de-vigil==0.8.0
   arsenal init cloudtrail-detect --dest /tmp/vigil-0.8.0-check   # 새 디렉터리
   ```

   그 디렉터리에서 3번의 점검을 PyPI에서 설치한 0.8.0으로 다시 한다.

---

# v0.7.3 패치 릴리스 절차

Pugio 파일 소스가 CSV 문자열 열의 빈 칸을 `''`가 아니라 NULL로 적재한다(#62). 그동안 이 값이
`validate: not_null`과 Censor의 NULL 검사를 통과했다. 내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 명령·옵션·스펙 필드·저장 형식·상태 파일이 바뀌지 않고 상태 마이그레이션도 없다. 빈 칸이
NULL이 되는 것은 숫자 열과 같게 맞춘 버그 수정이고, `''`에 기대던 변환은 CHANGELOG 업그레이드 노트에 적었다.
교차 핀 `>=0.7,<0.8` 유지, 신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.7.0 절차의 2번과 같다. 기대값은 "14 packages at v0.7.3", 산출물 28개.
3. 태그 `v0.7.3` 게시: `gh release create v0.7.3 --target <머지 커밋 SHA> --title v0.7.3 --generate-notes`
4. 게시 확인: 14개 패키지의 `https://pypi.org/pypi/<name>/0.7.3/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 0.7.3으로)
   - [ ] 문자열 열에 빈 칸이 있는 CSV를 `pugio run`으로 적재하면 그 칸이 NULL이고,
         `validate: not_null`이 위반으로 잡는다.
   - [ ] CHANGELOG `## [0.7.3]`의 날짜 (PR에서 2026-11-27로 기입. 태그가 다른 날이면 고친다).

---

# v0.7.2 패치 릴리스 절차

Aquila가 Parquet 데이터셋에 거짓 계약 경고를 내던 문제를 고친다(#60). NOT NULL은 파일 통계의 null 개수로,
`timestamp[s]` 계약은 Parquet이 저장하는 `timestamp[ms]`도 맞는 것으로 판단한다. 내역은
[CHANGELOG](../CHANGELOG.md).

**0.7.1이 PyPI에 없는 이유**: `v0.7.1` 태그가 #60 머지 28초 뒤 `--target main`으로 만들어져 #60까지
담겼고, 릴리스 실행(45777440288)은 취소됐다. 그래서 0.7.1은 게시되지 않았다. 태그는 그대로 두고 0.7.2가
0.7.0 이후 변경을 모두 처음 게시한다. 태그는 반드시 이 PR의 머지 커밋을 확인한 뒤 만든다.

**patch인 이유**: 명령·옵션·스펙 필드·Pugio 상태 파일은 바뀌지 않는다. 상태 마이그레이션이 하나 있다:
`aquila.db` v3 → v4(`null_counts` 테이블 추가만). 열 때 자동으로 올라가고 되돌릴 수 없다(0.7.0 이하가 v4를
거부). CHANGELOG 업그레이드 노트에 적었다. 교차 핀 `>=0.7,<0.8` 유지, 신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.7.0 절차의 2번과 같다. 기대값은 "14 packages at v0.7.2", 산출물 28개.
3. 태그 `v0.7.2` 게시: `gh release create v0.7.2 --target <머지 커밋 SHA> --title v0.7.2 --generate-notes`
4. 게시 확인: 14개 패키지의 `https://pypi.org/pypi/<name>/0.7.2/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 0.7.2로)
   - [ ] Parquet 싱크와 `timestamp[s]`·NOT NULL 계약이 있는 프로젝트에서 `aquila scan` 뒤
         `arsenal status`가 `alert: false`를 낸다.
   - [ ] 0.7.0으로 만든 `aquila.db`가 첫 명령에서 v4로 올라간다(`PRAGMA user_version` = 4).
   - [ ] CHANGELOG `## [0.7.2]`의 날짜 (PR에서 2026-11-26으로 기입. 태그가 다른 날이면 고친다).

---

# v0.7.1 패치 릴리스 절차 (태그만 있고 PyPI 미게시: 위 0.7.2 참고)

Censor Standard 단계(#57)와 멈춘 파이프라인 경고(#58)가 나간다. `censor audit --tier standard`가 실행
상태와 데이터를 읽어 신뢰성·최신성·데이터 건강을 채점하고, `--files`·`--duckdb`·`--table`로 프로젝트
없이 데이터셋을 감사한다. Quick 단계에는 `operability.freshness` 경고가 추가된다. 내역은
[CHANGELOG](../CHANGELOG.md).

**patch인 이유**: Censor는 experimental이고, 나머지 패키지의 명령·옵션·스펙 필드·저장 형식·상태 파일은
바뀌지 않는다(`arsenal-core`는 `MissingEnvError` 추가뿐). 리포트 스키마는 필드만 추가하고
`schema_version`은 1 그대로다. Censor 종료 코드 두 가지(읽을 수 없는 `arsenal.yaml` 1→2, 없는 디렉터리의
`censor report` 0→2)와 Quick 단계의 새 경고는 CHANGELOG 업그레이드 노트에 적었다. 교차 핀
`>=0.7,<0.8` 유지, 상태 마이그레이션·신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.7.0 절차의 2번과 같다. 기대값은 "14 packages at v0.7.1", 산출물 28개.
3. 태그 `v0.7.1` 게시: `gh release create v0.7.1 --target main --title v0.7.1 --generate-notes`
4. 게시 확인: 14개 패키지의 `https://pypi.org/pypi/<name>/0.7.1/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 0.7.1로)
   - [ ] `uv tool install --force de-arsenal==0.7.1 --with de-censor==0.7.1` 뒤 `arsenal.yaml`이 있는
         디렉터리에서 `censor audit . --tier standard`가 신뢰성·최신성·데이터 건강 항목을 출력한다.
   - [ ] `censor audit --files 'data/*.parquet' --key id`가 프로젝트 없이 등급을 낸다.
   - [ ] CHANGELOG `## [0.7.1]`의 날짜 (PR에서 2026-11-26으로 기입. 태그가 다른 날이면 고친다).

---

# v0.7.0 릴리스 절차

14번째 패키지 **Censor**(`de-censor`, experimental)가 처음 배포된다. 프로젝트를 실행하지 않고 파일만
읽어 등급을 매기는 감사 도구이고, `arsenal eval`로도 실행된다. 내역은 [CHANGELOG](../CHANGELOG.md),
사용자 절차는 [upgrade-0.7.md](upgrade-0.7.md).

**minor인 이유**: 새 PyPI 프로젝트가 들어가고 교차 핀을 `>=0.7,<0.8`로 옮긴다. 기존 명령·옵션·스펙
필드·저장 형식·상태 파일은 바뀌지 않고 상태 마이그레이션도 없다(StateStore v3, `aquila.db` v2 그대로).

**순서를 지켜야 하는 이유**: `main`에는 이미 `de-censor`가 들어 있어서 태그를 push하면 `release.yml`이
14개를 모두 올리려 한다. `de-censor`는 PyPI에 프로젝트가 없으므로, pending publisher 등록(4번)과 수동
최초 게시(5번)를 태그보다 먼저 한다. 그 전에 태그를 push하면 게시가 중간에 실패한다.

## 확정 정책

- 배포 패키지 14개를 v0.7.0으로 동기화한다: `arsenal-core`, `de-arsenal`, `pugio`, `de-gladius`,
  `de-scorpio`, `de-scutum`, `de-onager`, `spatha`, `de-augur`, `de-hasta`, `de-ballista`, `de-aquila`,
  `de-pilum`, **`de-censor`** (굵은 것은 PyPI 첫 게시).
- `de-arsenal`은 `de-censor`에 의존하지 않는다. `de-censor`가 `de-arsenal`에 의존한다. `arsenal eval`은
  Censor가 없으면 설치 안내를 내고 종료 코드 2로 끝난다.
- Censor는 Quick 단계(파일만 읽음)만 배포한다. `--tier standard`는 종료 코드 2다.
- 상태 표기: Censor는 **experimental**. 나머지는 0.6과 같다.

## 절차

1. 이 PR CI green → `main` 머지
2. `main`에서 검증

   ```bash
   uv sync
   uv run python scripts/check_release_metadata.py   # "14 packages at v0.7.0"
   uv run ruff check . && uv run ruff format --check .
   uv run pyright
   uv run python scripts/gen_schema_docs.py --check
   uv run pytest
   uv build --all-packages && ls dist/ | wc -l       # sdist + wheel × 14 = 28
   ```

3. 수동 점검
   - [ ] 새 디렉터리에서 `arsenal init csv-cleanup` → `arsenal run` → `censor audit .`이 등급을
         출력하고 종료 코드 1로 끝난다(레시피에 `validate`가 없어서 품질 가드가 실패한다).
   - [ ] 같은 디렉터리에서 `arsenal eval .`이 같은 등급을 낸다.
   - [ ] `.arsenal/censor/runs/`에 JSON과 Parquet, `reports/`에 Markdown이 생기고 `censor report`가 그
         실행을 보여 준다.
   - [x] CHANGELOG `## [0.7.0]`의 날짜 (PR에서 2026-11-25로 기입. 태그가 다른 날이면 고친다).
4. PyPI 준비 — 신규 배포명 1개 (계정 소유자). PyPI **Publishing → Pending publishers**에 등록한다.

   | 필드 | 값 |
   |---|---|
   | PyPI project name | `de-censor` |
   | Owner / Repository | `Meerkatia` / `de-arsenal` |
   | Workflow name | `release.yml` |
   | Environment name | `pypi` |

5. 검증 전용 실행 → `de-censor` 최초 게시 → 태그

   ```bash
   gh workflow run release.yml -f version=0.7.0 -f publish_package=none
   gh workflow run release.yml -f version=0.7.0 -f publish_package=de-censor
   gh release create v0.7.0 --target main --title v0.7.0 --generate-notes
   ```

   각 실행이 성공한 것을 확인한 뒤 다음 줄로 넘어간다. 태그 실행이 나머지 13개를 게시하고, 먼저 게시된
   `de-censor`는 `skip-existing`으로 건너뛴다.

6. 게시 확인 — 14개 모두 `200`, 새 환경 설치

   ```bash
   for p in arsenal-core de-arsenal pugio de-gladius de-scorpio de-scutum de-onager spatha \
            de-augur de-hasta de-ballista de-aquila de-pilum de-censor; do
     curl -s -o /dev/null -w "$p %{http_code}\n" "https://pypi.org/pypi/$p/0.7.0/json"
   done
   uv tool install --force de-arsenal==0.7.0 --with de-censor==0.7.0
   arsenal eval --tier quick .          # arsenal.yaml이 있는 디렉터리에서
   ```

---

# v0.6.17 패치 릴리스 절차

Augur의 읽기 전용 가드 보강이 전부다(#53). 0.6.16까지는 생성 SQL의 첫 단어만 검사해서, 주석으로
시작하거나 문장을 이어 붙이거나 `EXPLAIN ANALYZE`를 앞에 두면 `COPY`·`ATTACH`가 실행됐다. 이제
DuckDB 파서로 SELECT 한 문장만 통과시키고, 실행 연결은 카탈로그 폴더 밖 파일·URL·확장 설치를 막는다.
내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 명령·옵션·저장 형식·상태 파일이 바뀌지 않는다. 예전에 통과하던 쓰기·다중 문장 SQL이
이제 `NON_SELECT`로 기록되고, 카탈로그 밖 경로를 읽던 SQL은 실행 오류가 된다. 둘 다 원래 의도한
동작이다. `de-augur`의 `duckdb` 하한이 `>=1.3`으로 오른다(lock은 1.5.4). 교차 핀 `>=0.6,<0.7` 유지,
상태 마이그레이션·신규 PyPI 프로젝트 없음.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.17", 산출물 26개.
3. 태그 `v0.6.17` 게시: Releases → `v0.6.17` 새 태그, target `main`.
4. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.17/json`이 모두 `200`.
5. 수동 점검 (PyPI에서 설치한 0.6.17로)
   - [ ] 깨끗한 환경에서 `uv tool install de-augur==0.6.17` 뒤
         `python -c "from augur.generate import is_select; assert not is_select('-- x\nCOPY (SELECT 1) TO \'a.csv\'')"`.
   - [ ] `augur ask`가 기존처럼 답한다(기본 모델 `claude-sonnet-5-5`).

---

# v0.6.16 패치 릴리스 절차

PyPI의 0.6.15 Augur가 Anthropic API에 `temperature`를 보내, Claude 5.x 모델이 첫 요청부터 400으로
거부하던 문제의 수정이 핵심이다. 함께 나가는 것: Augur 기본 Anthropic 모델 `claude-sonnet-5-5`,
experimental `pugio transfer run|status`와 새 extra `hive`(`impyla`). 내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 기존 명령·옵션·저장 형식·상태 파일이 바뀌지 않는다. `pugio transfer`는 새 하위 명령이고
상태를 별도 파일(`<state_dir>/<name>.transfer.db`)에 둔다. Augur 기본 모델은 바뀌지만 `--model`로 고를 수
있다. 교차 핀 `>=0.6,<0.7`을 유지하고, 상태 마이그레이션과 신규 PyPI 프로젝트가 없다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.16", 산출물 26개.
3. 수동 점검 (PyPI에서 설치한 0.6.16으로)
   - [ ] 깨끗한 환경에서 `uv tool install de-augur==0.6.16` 뒤 `ANTHROPIC_API_KEY`로 `augur ask`가
         400 없이 답한다(기본 모델 `claude-sonnet-5-5`).
   - [ ] `uv tool install "de-arsenal[redshift,hive]==0.6.16"` 뒤 `pugio transfer --help`와
         `pugio transfer status examples/transfer/hive-to-redshift.yaml`(`no runs yet`)이 동작한다.
   - [ ] CHANGELOG `## [0.6.16]`의 날짜 (PR에서 2026-11-25로 기입. 태그가 다른 날이면 고친다).
4. 태그 `v0.6.16` 게시 (계정 소유자): 웹의 Releases → Draft a new release → `v0.6.16` 새 태그, target `main`.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.16/json`이 모두 `200`.

---

# v0.6.15 패치 릴리스 절차

`uv tool install de-arsenal`(과 pipx)이 `arsenal`만 PATH에 올려, 문서의 `pugio status`·`gladius compile`이
command not found가 되던 문제의 수정이다. `de-arsenal`이 `pugio`·`gladius` 명령도 선언한다. 내역은
[CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 명령 두 개가 PATH에 더 올라올 뿐, 명령·옵션·저장 형식·상태 파일이 바뀌지 않는다. 교차 핀
`>=0.6,<0.7`을 유지하고, 상태 마이그레이션과 신규 PyPI 프로젝트가 없다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.15", 산출물 26개.
3. 수동 점검 (PyPI에서 설치한 0.6.15로)
   - [ ] 깨끗한 환경에서 `uv tool install de-arsenal==0.6.15` 뒤 `arsenal`·`pugio`·`gladius`가 모두 PATH에 있다.
         `arsenal init csv-cleanup` → `arsenal run` → `pugio status collect.yaml`과 `arsenal collect status collect.yaml`이
         같은 결과, `gladius compile transform.yaml`이 SQL을 출력한다.
   - [ ] CHANGELOG `## [0.6.15]`의 날짜 (PR에서 2026-11-24로 기입. 태그가 다른 날이면 고친다).
4. 태그 `v0.6.15` 게시 (계정 소유자): 웹의 Releases → Draft a new release → `v0.6.15` 새 태그, target `main`.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.15/json`이 모두 `200`.

---

# v0.6.14 패치 릴리스 절차

0.6.13 사내 저장소 점검에서 나온 문제의 수정이다. 내역은 [CHANGELOG](../CHANGELOG.md).

- 같은 순간 시작한 두 실행이 수집 단계 `register_stream_writer`의 공유 임시 파일 때문에
  `FileNotFoundError`로 죽던 문제. 프로세스마다 임시 파일을 따로 쓴다.
- `schema_drift: block`이 실행의 첫 파일만 비교해, 뒤쪽 파일의 컬럼 이름 변경이 그대로 적재되던 문제.
  파일 소스는 실행 안의 모든 파일을 첫 파일과 비교한다.
- `on_violation: split`으로 DLQ에 행이 남아도 `arsenal status`가 `alert: false`이던 문제.
  `rejected_rows`를 보고하고 0보다 크면 alert.
- `column_types`를 첫 적재 뒤에 고정했을 때의 drift 오류에 다시 적재하는 방법을 안내한다.

**patch인 이유**: 명령, 옵션, 저장 형식, 상태 파일이 바뀌지 않는다. `arsenal status` 출력에 필드 하나
(`rejected_rows`)가 더해진다. 교차 핀 `>=0.6,<0.7`을 유지하고, 상태 마이그레이션과 신규 PyPI 프로젝트가 없다.

**사용자 고지 (CHANGELOG Upgrade notes와 같음):** `split` 사용 시 DLQ에 행이 있으면 `arsenal status`
exit 1. `schema_drift: block`/`warn`에서 한 실행의 파일끼리 컬럼이 다르면 실패/경고.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.14", 산출물 26개.
3. 수동 점검 (PyPI에서 설치한 0.6.14로)
   - [ ] `arsenal init csv-cleanup`, `schema_drift: block` 추가, `arsenal run` 뒤 `input/`에 같은 컬럼의
         `m.csv`와 `customer`를 `client`로 바꾼 `z.csv`를 넣고 `arsenal run` → `added=client; removed=customer
         in z.csv` 오류, `arsenal status` exit 1.
   - [ ] `validate: {rules: [{field: amount, min: 0}], on_violation: split}`과 음수 금액 행 하나 →
         `pugio status`에 `rejected_rows: 1`, `arsenal status` exit 1. 원본을 고치고 `pugio dlq retry` →
         `arsenal run` → exit 0.
   - [ ] 새 프로젝트에서 `arsenal run` 두 개를 같은 순간에 여러 번 띄워 traceback이 없는지 본다.
   - [ ] CHANGELOG `## [0.6.14]`의 날짜 (PR에서 2026-11-24로 기입. 태그가 다른 날이면 고친다).
4. 태그 `v0.6.14` 게시 (계정 소유자): 웹의 Releases → Draft a new release → `v0.6.14` 새 태그, target `main`.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.14/json`이 모두 `200`.

---

# v0.6.13 패치 릴리스 절차

0.6.12 점검에서 나온 두 문제의 수정이다. 내역은 [CHANGELOG](../CHANGELOG.md).

- 두 실행이 수집을 지나 변환에서 겹치면 같은 `<output>.tmp`를 써서 한쪽이 `FileNotFoundError`
  traceback으로 죽었다. 변환이 `<output>.lock`에 OS 락(`flock` / `msvcrt.locking`)을 잡고, 겹친 쪽은
  `transform ... is busy`로 멈춘다. 락은 프로세스가 죽으면 OS가 푼다.
- 적재에 실패한 파일을 지워도 unit이 `failed`로 남아 `arsenal status`가 계속 exit 1을 냈다. 폴더를 끝까지
  읽은 실행 뒤 파일이 없는 failed/quarantined unit은 `withdrawn`이 된다.

**patch인 이유**: 명령, 옵션, 저장 형식이 바뀌지 않는다. `units.status`는 자유 텍스트 컬럼이라 새 값
`withdrawn`에 마이그레이션이 필요 없다. 교차 핀 `>=0.6,<0.7`을 유지하고, 신규 PyPI 프로젝트가 없다.

**사용자 고지 (CHANGELOG Upgrade notes와 같음):** 새 unit 상태 `withdrawn`, 출력 옆의 빈 `<output>.lock` 파일.

1. 이 PR CI green(Windows 포함: `msvcrt.locking` 경로는 Windows CI에서만 실행된다) → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.13", 산출물 26개.
3. 수동 점검 (PyPI에서 설치한 0.6.13으로)
   - [ ] 행이 많은 CSV 몇 개로 `arsenal init csv-cleanup` 프로젝트를 만들고 `arsenal run`을 둘 동시에 3번
         띄운다. traceback 없이 한쪽이 `is busy`로 멈추고, `data/clean`의 행 수와 고유 id 수가 같다.
   - [ ] `printf 'id,customer,zip,amount\n1,"Alice\n' > input/bad.csv` → `arsenal run`(실패) →
         `rm input/bad.csv` → `arsenal run` → `pugio status collect.yaml`에 `withdrawn: 1`,
         `arsenal status` exit 0.
   - [ ] CHANGELOG `## [0.6.13]`의 날짜 (PR에서 2026-11-24로 기입. 태그가 다른 날이면 고친다).
4. 태그 `v0.6.13` 게시 (계정 소유자): 웹의 Releases → Draft a new release → `v0.6.13` 새 태그, target `main`.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.13/json`이 모두 `200`.

---

# v0.6.12 패치 릴리스 절차

`arsenal status`가 `pipelines:`의 수집 파이프라인을 보고하지 않아 수집이 실패해도 `alert: false`에
exit 0을 내던 문제와, 새 프로젝트에서 두 실행이 동시에 시작하면 상태 DB를 만들다 `database is locked`로
죽던 문제의 수정이다(#43). 내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 명령, 옵션, 저장 형식, 상태 파일이 바뀌지 않는다. 마이그레이션은 기존 것을 쓰기 락
안에서 스키마 버전을 다시 읽도록 고쳤을 뿐 새로 추가하지 않았다. 교차 핀 `>=0.6,<0.7`을 유지하고, 신규
PyPI 프로젝트가 없다.

**사용자 고지 (CHANGELOG Upgrade notes와 같음):** 수집 파이프라인에 `failed`·`quarantined` unit이 있으면
`arsenal status`가 exit 1을 낸다. 출력만 보려고 `set -e`나 CI 단계 안에서 돌리던 스크립트는 거기서 멈춘다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.12", 산출물 26개.
3. 수동 점검
   - [ ] PyPI에서 설치한 0.6.12로, 새 디렉터리에서 `arsenal init csv-cleanup` 뒤 `arsenal status`가
         `pipelines`에 `never-run`을 보고하고 exit 0이다. 이어서
         `printf 'id,customer,zip,amount\n1,"Alice\n' > input/bad.csv` → `arsenal run`(CSV 파싱 오류)
         → `arsenal status`가 `alert: true`, `units: {"failed": 1}`, exit 1이다. (PR에서 소스 체크아웃으로
         같은 순서를 돌려 이 결과를 확인했다.)
   - [ ] CHANGELOG `## [0.6.12]`의 날짜 (PR에서 2026-11-24로 기입. 태그가 다른 날이면 고친다).
4. `git tag v0.6.12 && git push origin v0.6.12` (계정 소유자). 신규 프로젝트가 없으므로 수동 최초 게시는 필요 없다.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.12/json`이 모두 `200`. 게시 직후 인덱스가
   늦으면 `pugio`가 이전 버전으로 잡힐 수 있으니 버전을 함께 본다.

---

# v0.6.11 패치 릴리스 절차

새로 설치하면 DuckDB 2.0이 잡히는데, 0.6.10은 lock의 1.5.4로만 테스트돼 Postgres 게시마다
`UserWarning`을 냈다. 그 수정과, 허용 범위의 최신 의존성으로 테스트하는 CI(`latest-deps`)다.
내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 동작은 같고 경고와 불필요한 복사가 사라진다. 옵션, 저장 형식, 상태 파일이 바뀌지
않는다. 교차 핀 `>=0.6,<0.7`을 유지하고, 상태 마이그레이션과 신규 PyPI 프로젝트가 없다.

1. 이 PR CI green(`latest-deps` 포함) → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.11", 산출물 26개.
3. CHANGELOG `## [0.6.11]`의 날짜 (PR에서 2026-11-23으로 기입. 태그가 다른 날이면 고친다).
4. `git tag v0.6.11 && git push origin v0.6.11` (계정 소유자). 신규 프로젝트가 없으므로 수동 최초 게시는 필요 없다.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.11/json`이 모두 `200`. 깨끗한 환경에
   `de-arsenal[postgres,excel]==0.6.11`을 설치해 DuckDB가 2.x로 잡힌 상태에서 Postgres 게시가 경고
   없이 끝나는지 본다. 게시 직후 인덱스가 늦으면 `pugio`가 이전 버전으로 잡힐 수 있으니 버전을 함께 본다.

---

# v0.6.10 패치 릴리스 절차

`arsenal dataset apply`가 검수한 스냅샷을 Postgres 테이블에도 게시하는 옵션
(`--postgres-table schema.table`, `--postgres-dsn-env`)이다. 내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 옵션 두 개를 더할 뿐이고, 지정하지 않으면 동작이 0.6.9와 같다. 저장 형식
(`.arsenal/dataset.duckdb`)과 상태 파일은 바뀌지 않는다. 의존성은 이미 있는 `postgres` extra를
쓴다. 교차 핀 `>=0.6,<0.7`을 유지하고, 상태 마이그레이션과 신규 PyPI 프로젝트가 없다.
`pugio.sinks.postgres._pg_type`이 공개 이름 `pg_column_type`이 됐다. 밑줄로 시작하는 내부
이름이라 호환 약속 대상이 아니다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.10", 산출물 26개.
   Docker가 켜진 머신에서 돌려 Postgres 테스트가 skip되지 않게 한다(`10 skipped` 안팎).
3. 수동 점검
   - [ ] 회사 Postgres의 테스트 스키마에 `arsenal dataset apply --postgres-table <schema>.<table>
         --postgres-dsn-env <VAR>`로 실제 대장을 한 번 게시하고, 다른 계정에서 조회되는지 본다.
         같은 테이블에 뷰를 하나 만든 뒤 다시 `apply`해서 뷰가 남는지 본다.
   - [ ] CHANGELOG `## [0.6.10]`의 날짜 (PR에서 2026-11-23으로 기입. 태그가 다른 날이면 고친다).
4. `git tag v0.6.10 && git push origin v0.6.10` (계정 소유자). 신규 프로젝트가 없으므로 수동 최초 게시는 필요 없다.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.10/json`이 모두 `200`. 게시 직후에는
   인덱스가 늦게 갱신돼 `pugio`가 이전 버전으로 설치될 수 있으니 버전을 함께 확인한다.

---

# v0.6.9 패치 릴리스 절차

`arsenal dataset`의 Excel 입력(`.xlsx`·`.xlsm`·`.xlsb`·`.xls`), 파일 소스의 `.xlsb`·`.xlsm`
자동 판별, postgres/mysql `DatabaseSource`의 인증 실패를 재시도하지 않고 바로 멈추게 한 수정이다.
내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 거부되던 입력 형식을 받아들이고, 재시도하던 영구 오류를 바로 실패시킨다.
`de-arsenal`에 `excel` extra가 새로 생기지만 기존 설치와 명령, 옵션, 저장 형식
(`.arsenal/dataset.duckdb`)은 바뀌지 않는다. 교차 핀 `>=0.6,<0.7`을 유지하고, 상태
마이그레이션과 신규 PyPI 프로젝트가 없다.

**동작 변화:** 잘못된 비밀번호·없는 DB로 실패하던 scanner 소스는 이제 재시도
없이 바로 failed가 된다. 재시도 횟수에 기대던 모니터링이 있다면 더 빨리 실패를 보게 된다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.9", 산출물 26개.
3. 수동 점검
   - [ ] `uv tool install "de-arsenal[excel]==0.6.9"` 뒤 실제 `.xlsb` 대장 폴더에서
         `arsenal dataset preview --files '*.xlsb' --key <사번 열>`이 행 수와 앞자리 0을 그대로
         보여 준다. 이 저장소에는 `.xlsb` 샘플이 없어 실제 파일로 읽어 본 적이 없다.
   - [ ] 틀린 비밀번호로 postgres(또는 mysql) `DatabaseSource`를 한 번 실행해 재시도 없이 바로
         failed가 되는지 본다. 메시지 문구로 판별하므로 서버 `lc_messages`가 영어가 아니면 다시
         재시도로 분류될 수 있다.
   - [ ] CHANGELOG `## [0.6.9]`의 날짜 (PR에서 2026-11-23으로 기입. 태그가 다른 날이면 고친다).
4. `git tag v0.6.9 && git push origin v0.6.9` (계정 소유자). 신규 프로젝트가 없으므로 수동 최초 게시는 필요 없다.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.9/json`이 모두 `200`.

---

# v0.6.8 패치 릴리스 절차

`arsenal dataset`이 전부 NULL인 컬럼이 있는 JSONL 스냅샷을 스키마 변경으로 거부하던 문제의
수정과, Cloudflare D1 테이블을 스냅샷으로 내보내는 예제다. 내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 거부되던 입력 하나를 받아들이게 하는 수정이다. 명령, 옵션, 저장 형식
(`.arsenal/dataset.duckdb`)은 바뀌지 않는다. 교차 핀 `>=0.6,<0.7`을 유지하고, 상태
마이그레이션과 신규 PyPI 프로젝트가 없다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.8", 산출물 26개.
3. CHANGELOG `## [0.6.8]`의 날짜 (PR에서 2026-11-22로 기입. 태그가 다른 날이면 고친다).
4. `git tag v0.6.8 && git push origin v0.6.8` (계정 소유자). 신규 프로젝트가 없으므로 수동 최초 게시는 필요 없다.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.8/json`이 모두 `200`.
6. 출시 후 권장: PyPI에서 설치한 0.6.8로 `examples/real-world/d1-snapshot`의 JSONL 경로를 한 번
   돌리고, 한 컬럼을 전부 NULL로 만든 스냅샷이 `updated`로 보고되는지 확인한다.

---

# v0.6.6 패치 릴리스 절차

손으로 고친 스펙을 실행 전에 검증하는 `arsenal check`, stale일 때 exit 1을 내도록 고친
`pugio status --max-age-seconds`, 그리고 에이전트 스킬 플러그인(`plugins/de-arsenal`)이다.
내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 새 명령 하나를 추가하고, 문서(`examples/deploy/README.md`)가 이미 exit 1로
적고 있던 동작을 문서대로 고친다. YAML 필드와 상태 파일은 바뀌지 않는다. 교차 핀
`>=0.6,<0.7`을 유지하고, 상태 마이그레이션과 신규 PyPI 프로젝트가 없다.

**사용자 고지 (CHANGELOG Upgrade notes와 같음):** `pugio status --max-age-seconds`를 출력만
보려고 돌리던 스크립트가 `set -e`나 CI 단계 안에 있으면 stale일 때 거기서 멈춘다.

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.6", 산출물 26개.
3. 수동 점검
   - [ ] 새 디렉터리에서 `arsenal init csv-cleanup` → `arsenal check`가 `all specs valid`를
         내고, `collect.yaml`의 `type: parquet`를 오타로 바꾸면 exit 1이 된다.
   - [ ] Claude Code에서 `/plugin marketplace add Meerkatia/de-arsenal` →
         `/plugin install de-arsenal@de-arsenal`이 되고 스킬 7개가 보인다. 매니페스트는 JSON
         문법만 확인했고 실제 설치는 해 본 적이 없다.
   - [ ] CHANGELOG `## [0.6.6]`의 날짜 (PR에서 2026-11-22로 기입. 태그가 다른 날이면 고친다).
4. `git tag v0.6.6 && git push origin v0.6.6` (계정 소유자). 신규 프로젝트가 없으므로 수동 최초 게시는 필요 없다.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.6/json`이 모두 `200`.
6. 출시 후 권장: 스킬을 실제 REST API와 DB 소스, cron에 한 번씩 써 본다. 스킬의 그 부분은
   스키마 문서와 `examples/deploy`를 보고 썼고 실행된 적이 없다.

---

# v0.6.5 패치 릴리스 절차

Trino에서 읽기 위한 두 가지 추가다: Iceberg sink(`pugio[iceberg]`)와 `pugio ddl`.
내역은 [CHANGELOG](../CHANGELOG.md).

**patch인 이유**: 새 sink 타입과 새 명령만 추가하고 기존 동작은 바꾸지 않는다. 교차 핀
`>=0.6,<0.7`을 유지하고, 상태 마이그레이션과 신규 PyPI 프로젝트가 없다.

**순서 주의**: `v0.6.0` 태그가 `97f57e7`에 올라가 13개 패키지가 게시된 뒤에 이 PR을 머지한다.
먼저 머지하면 `main`의 버전이 0.6.5라 `v0.6.0` 태그 실행이 메타데이터 검사에서 실패한다
(그 경우 `git tag v0.6.0 97f57e7`처럼 커밋을 지정해 태그한다).

1. 이 PR CI green → `main` 머지
2. `main`에서 검증: 아래 0.6.0 절차의 2번과 같다. 기대값은 "13 packages at v0.6.5", 산출물 26개.
3. CHANGELOG `## [0.6.5]`의 날짜를 확인한다 (PR에서 2026-11-18로 기입).
4. `git tag v0.6.5 && git push origin v0.6.5` (계정 소유자). 신규 프로젝트가 없으므로 수동 최초 게시는 필요 없다.
5. 게시 확인: 13개 패키지의 `https://pypi.org/pypi/<name>/0.6.5/json`이 모두 `200`.
6. 출시 후 권장: 실제 카탈로그(REST/Glue)와 S3에 Iceberg sink로 한 번 쓰고 Trino에서 조회한다.
   `pugio ddl`이 출력한 문장을 Trino에서 한 번 실행한다. 둘 다 그 환경에서 검증된 적이 없다.

---

# v0.6.0 릴리스 절차

13번째 패키지 **Pilum**(`de-pilum`, experimental)이 처음 배포된다. 내역은
[CHANGELOG](../CHANGELOG.md), 사용자 절차는 [upgrade-0.6.md](upgrade-0.6.md).

**minor인 이유**: 새 배포 패키지가 들어가고, 파일 소스의 동작 세 가지가 호환되지 않게 바뀐다
(매칭 0건은 에러, 앞자리 0 컬럼은 문자열, 파일 간 타입 불일치는 경고). 교차 핀을
`>=0.6,<0.7`로 옮긴다. 상태 마이그레이션은 없다(StateStore v3, `aquila.db` v2 그대로).

## 확정 정책

- 배포 패키지 13개를 v0.6.0으로 동기화한다: `arsenal-core`, `de-arsenal`, `pugio`,
  `de-gladius`, `de-scorpio`, `de-scutum`, `de-onager`, `spatha`, `de-augur`, `de-hasta`,
  `de-ballista`, `de-aquila`, **`de-pilum`** (굵은 것은 PyPI 첫 게시).
- `de-arsenal` 기본 설치는 Pilum을 끌어오지 않는다. `de-arsenal[dispatch]` extra다.
- `de-pilum`은 워크스페이스 패키지 중 `arsenal-core`에만 의존한다.
- 상태 표기: Arsenal·Pugio·Gladius **stable**, Onager·Scutum·Scorpio·Spatha·Hasta·Ballista
  **beta**, Aquila **preview**, Augur·Pilum **experimental**.

## 절차

1. 이 PR CI green → `main` 머지
2. `main`에서 검증

   ```bash
   uv sync
   uv run python scripts/check_release_metadata.py   # "13 packages at v0.6.0"
   uv run ruff check . && uv run ruff format --check .
   uv run pyright
   uv run python scripts/gen_schema_docs.py --check
   uv run pytest
   uv build --all-packages && ls dist/ | wc -l       # sdist + wheel × 13 = 26
   ```

3. 수동 점검
   - [ ] 새 디렉터리에서 README 첫 블록 그대로: `arsenal init csv-cleanup` → `arsenal run` →
         `arsenal query ...`가 3행을 보여 준다.
   - [ ] `de_arsenal` wheel에 `arsenal/recipes/csv-cleanup/input/sample.csv`가 들어 있다
         (`unzip -l dist/de_arsenal-0.6.0-*.whl | grep sample.csv`).
   - [ ] `examples/pilum`의 주석대로 실행해 두 번째 `pilum run`이 0건을 보낸다.
   - [ ] Redshift sink를 테스트용 테이블에 `load: insert`와 `load: copy`로 한 번씩 돌린다. 실제
         클러스터에서 검증된 적이 없다. 안 되면 CHANGELOG에 그대로 적고 experimental로 둔다.
   - [ ] `examples/deploy`의 워크플로와 Dockerfile을 한 번씩 실행·빌드한다.
   - [x] CHANGELOG `## [0.6.0]`의 날짜 (PR에서 2026-11-18로 기입. 태그가 다른 날이면 고친다).
4. PyPI 준비 — 신규 배포명 1개 (계정 소유자). PyPI **Publishing → Pending publishers**에 등록한다.

   | 필드 | 값 |
   |---|---|
   | PyPI project name | `de-pilum` |
   | Owner / Repository | `Meerkatia` / `de-arsenal` |
   | Workflow name | `release.yml` |
   | Environment name | `pypi` |

5. 검증 전용 실행 → `de-pilum` 최초 게시 → 태그

   ```bash
   gh workflow run release.yml -f version=0.6.0 -f publish_package=none
   gh workflow run release.yml -f version=0.6.0 -f publish_package=de-pilum
   git tag v0.6.0 && git push origin v0.6.0
   ```

   태그 실행이 나머지 12개를 게시하고, 먼저 게시된 `de-pilum`은 `skip-existing`으로 건너뛴다.

6. 게시 확인 — 13개 모두 `200`, 새 venv 설치

   ```bash
   for p in arsenal-core de-arsenal pugio de-gladius de-scorpio de-scutum de-onager spatha \
            de-augur de-hasta de-ballista de-aquila de-pilum; do
     curl -s -o /dev/null -w "$p %{http_code}\n" "https://pypi.org/pypi/$p/0.6.0/json"
   done
   uv tool install --force "de-arsenal[streaming,distributed,catalog,dispatch]==0.6.0"
   arsenal --help && pilum --help
   ```

7. GitHub Release `v0.6.0`

   ```bash
   gh release create v0.6.0 --title v0.6.0 --notes-file <(sed -n '/^## \[0.6.0\]/,/^## \[0.5.3\]/p' CHANGELOG.md | sed '$d')
   ```

**0.5.3 릴리스에서 확인된 것:**

- Claude 세션에서는 태그 push와 `release.yml` 수동 실행이 되지 않는다(403, 또는 원격에 태그가
  생기지 않음). 4~5번은 계정 소유자가 직접 한다. `gh` 대신 GitHub 웹의 Releases → "Draft a new
  release"에서 새 태그 `v0.6.0`으로 Release를 만들어도 `release.yml`이 실행된다. 태그로 시작된
  실행도 `verify-and-build`를 통과해야 게시하므로, 검증 전용 실행을 생략해도 안전장치는 남는다.
- `ballista-e2e`는 Docker 빌드 중 Maven Central 429로 실패할 수 있다. 코드와 무관하며 다시 돌리면 된다.
- PR #23(`claude/peaceful-rubin-2er7lh`: 실데이터 실험 문서, Augur `OPENAI_BASE_URL`)의 커밋은 이
  브랜치에 병합돼 있다. 어느 쪽을 먼저 머지해도 된다.

실패 시: PyPI에 올라간 버전은 덮어쓸 수 없다. 일부만 게시된 상태에서 결함이 나오면 13개 전체를
0.6.1로 다시 릴리스하고 0.6.0은 yank한다.

---

# v0.5.3 패치 릴리스 절차 (참고: 마지막 patch)

실데이터 도그푸딩에서 찾은 조용한 데이터 손실 두 건의 수정이다. 내역은
[CHANGELOG](../CHANGELOG.md#053---2026-11-18).

- **수정:** `github-issues` 레시피·예제·Pugio README의 `mode: offset, param: page`가 첫
  페이지만 수집하던 문제. CSV에서 값이 전부 `NA`인 컬럼이 null 타입으로 추론돼 값을 잃던 문제.
- **추가:** `type: file` 소스의 `null_values` (기본 `[""]`).

**patch인 이유**: 바뀌는 동작 두 가지가 모두 데이터를 잃던 경로다. offset 모드에 페이지
번호형 `param`을 쓰던 스펙은 이미 페이지를 건너뛰고 있었고, `NA`를 null로 읽던 동작은 파일
분할 방식에 따라 결과가 달라졌다. 교차 핀 `>=0.5,<0.6`을 유지하고, 상태 마이그레이션과 신규
PyPI 프로젝트가 없다.

**사용자 고지 (CHANGELOG Upgrade notes와 같음):**
- `mode: offset`에 `page`·`page_number`·`pageNo` 같은 `param`을 쓰면 이제 스펙 검증
  에러다. 메시지대로 `mode: page`로 바꾼다.
- CSV의 `NA`·`N/A`·`null`은 이제 문자열로 읽힌다. 이 토큰을 결측값으로 쓰는 숫자 컬럼은
  `null_values: ["", "NA"]`처럼 지정해야 숫자로 남는다.

## 절차

1. 이 PR CI green → `main` 머지
2. `main`에서 검증

   ```bash
   uv sync
   uv run python scripts/check_release_metadata.py   # "12 packages at v0.5.3"
   uv run ruff check . && uv run ruff format --check .
   uv run pyright
   uv run python scripts/gen_schema_docs.py --check
   uv run pytest
   uv build --all-packages && ls dist/ | wc -l       # 24
   ```

3. CHANGELOG의 `## [0.5.3]`에 날짜가 들어갔는지 확인한다 (머지 전 PR에서 2026-11-18로 기입).
4. 검증 전용 수동 실행 후 태그

   ```bash
   gh workflow run release.yml -f version=0.5.3 -f publish_package=none
   git tag v0.5.3 && git push origin v0.5.3
   ```

5. 게시 확인 — 12개 모두 `200`, 새 venv 설치

   ```bash
   for p in arsenal-core de-arsenal pugio de-gladius de-scorpio de-scutum de-onager spatha \
            de-augur de-hasta de-ballista de-aquila; do
     curl -s -o /dev/null -w "$p %{http_code}\n" "https://pypi.org/pypi/$p/0.5.3/json"
   done
   uv tool install --force "de-arsenal[streaming,distributed,catalog]==0.5.3"
   ```

6. GitHub Release `v0.5.3`

   ```bash
   gh release create v0.5.3 --title v0.5.3 --notes-file <(sed -n '/^## \[0.5.3\]/,/^## \[0.5.2\]/p' CHANGELOG.md | sed '$d')
   ```

실패 시 처리는 아래 0.5.0 절차와 같다(PyPI 재게시 불가 → 0.5.4).

---

# v0.5.0 릴리스 절차 (참고: 마지막 minor)

카탈로그 릴리스다. 12번째 패키지 **Aquila**(`de-aquila`)가 처음 배포된다 — 레포의
스펙·상태 DB(읽기 전용)·Parquet footer를 스캔해 데이터셋·스키마 이력·도구 간 lineage·
계약·태그를 `.arsenal/aquila.db` 하나에 기록하며, 다른 도구는 Aquila에 의존하지 않는다.
전체 내역은 [CHANGELOG](../CHANGELOG.md), 사용자 절차는 [upgrade-0.5.md](upgrade-0.5.md).

**minor인 이유**: 새 배포 패키지와 `arsenal status`의 새 alert 조건(계약 불일치,
`[catalog]` extra 사용 시)이 들어간다. 0.x에서 minor가 호환 축이므로 교차 패키지 핀을
`>=0.5,<0.6`으로 옮긴다. StateStore 스키마는 v3 그대로이고 마이그레이션은 없다.

> 이전 릴리스: v0.4.0은 2026-11-17에 11개 패키지로 게시됐다. 그 절차(StateStore v3,
> 신규 3개 부트스트랩)는 이 문서의 git 이력과 [upgrade-0.4.md](upgrade-0.4.md)에 있다.

## 확정 정책

- 배포 패키지 12개를 v0.5.0으로 동기화한다: `arsenal-core`, `de-arsenal`, `pugio`,
  `de-gladius`, `de-scorpio`, `de-scutum`, `de-onager`, `spatha`, `de-augur`, `de-hasta`,
  `de-ballista`, **`de-aquila`** (굵은 것은 PyPI 첫 게시).
- 교차 패키지 의존 범위는 `>=0.5,<0.6`.
- 루트 workspace 프로젝트는 배포하지 않으므로 `0.0.0`을 유지한다.
- 모든 패키지는 저장소 루트와 같은 Apache-2.0 `LICENSE`를 배포물에 포함한다
  (`check_release_metadata.py`가 확인).
- `de-arsenal` 기본 설치는 Aquila·Hasta·Ballista와 Spark·Kubernetes·Iceberg·Kafka·obstore·
  psycopg를 끌어오지 않는다. Aquila는 `de-arsenal[catalog]` extra.
- `de-aquila`는 `arsenal-core`·`de-scorpio`·`pyarrow`·`pyyaml`·`typer`에만 의존한다.
- 상태 표기: Hasta·Ballista **beta**, Aquila **preview**, Augur **experimental**.

## 머지 순서

1. #19 `feat/p2-phase5-aquila` → `main` (Aquila AQ-0~AQ-4, 0.5.0 버전·문서)
2. `main`에서 아래 검증 후 태그

## 태그 전 검증

```bash
uv sync
uv run python scripts/check_release_metadata.py   # "12 packages at v0.5.0"
uv run ruff check .
uv run ruff format --check .
uv run pyright
uv run python scripts/gen_schema_docs.py --check
uv run pytest
uv build --all-packages
ls dist/ | wc -l                                  # sdist + wheel × 12 = 24
```

CI에서 확인할 것: `ci.yml`(3 OS × Python 3.11/3.12, `portable-equivalence`) green.
Ballista 코드는 바뀌지 않았으므로 `ballista-e2e.yml`은 마지막 `main` 실행 결과로 충분하다.

수동 점검:

- [ ] 새 venv에 `pip install de-arsenal`만 했을 때 `de-aquila`가 없다
      (`packages/arsenal/tests/test_base_install.py`가 workspace에서 같은 것을 확인).
- [ ] 실제 프로젝트에서 `aquila scan`을 두 번 돌려 `totals`가 같다.
- [ ] CHANGELOG의 `## [0.5.0] - TBD`를 실제 날짜로 바꾼다.

## PyPI 준비 — 신규 배포명 1개 (계정 소유자)

`de-aquila`만 PyPI 첫 게시 대상이다. PyPI 계정의 **Publishing → Pending publishers**에
등록한다. 같은 저장소·workflow·환경 조합의 pending publisher는 한 번에 하나만 둘 수
있으므로(0.4.0 때 확인), 등록 → 수동 최초 게시 → 성공 확인 순서를 지킨다.

| 필드 | 값 |
|---|---|
| PyPI project name | `de-aquila` |
| Owner / Repository | `Meerkatia` / `de-arsenal` |
| Workflow name | `release.yml` |
| Environment name | `pypi` |

## GitHub 릴리스

검증만 하는 수동 실행:

```bash
gh workflow run release.yml -f version=0.5.0 -f publish_package=none
gh run list --workflow release.yml --limit 1
```

`de-aquila` 최초 게시(pending publisher 등록 후, 검증된 `main` 커밋에서):

```bash
gh workflow run release.yml -f version=0.5.0 -f publish_package=de-aquila
```

성공을 확인한 뒤 태그를 push한다. 태그 실행이 나머지 11개를 게시하고, 먼저 게시된
`de-aquila` 파일은 `skip-existing`으로 건너뛴다.

```bash
git tag v0.5.0
git push origin v0.5.0
```

## 게시 후 확인

PyPI의 `/pypi/<name>/json`은 CDN 캐시로 몇 분간 이전 최신 버전을 보일 수 있다.
버전별 엔드포인트로 확인한다.

```bash
for p in arsenal-core de-arsenal pugio de-gladius de-scorpio de-scutum de-onager spatha \
         de-augur de-hasta de-ballista de-aquila; do
  curl -s -o /dev/null -w "$p %{http_code}\n" "https://pypi.org/pypi/$p/0.5.0/json"
done
uv tool install --force "de-arsenal[streaming,distributed,catalog]==0.5.0"
arsenal --help && aquila --help && hasta --help && ballista --help
```

- 12개 모두 `200`이고, PyPI 프로젝트 페이지에 README가 렌더된다.
- GitHub Release 노트에 CHANGELOG 0.5.0 항목과 upgrade-0.5.md 링크를 붙인다.

## 실패 시 처리

PyPI에 업로드된 버전은 같은 번호로 덮어쓰지 않는다. 일부만 게시된 상태에서 결함이
발견되면 수정 후 **12개 전체를 0.5.1로** 다시 릴리스하고(핀이 `>=0.5,<0.6`이라 자동
선택), 0.5.0은 PyPI에서 yank한다.

## 이름 원칙

배포명만 `de-` 접두어를 쓰고 import·CLI 이름은 짧은 이름을 유지한다(`aquila`, `hasta`,
`ballista`, `gladius` …). import 이름 변경은 별도 마이그레이션 릴리스와 deprecation 기간을 둔다.
