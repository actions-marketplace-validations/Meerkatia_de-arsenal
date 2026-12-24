# 로컬 랩: TPC-H 데이터로 Spark on Kubernetes 돌려 보기

[English](local-lab.md)

PC 한 대로 데이터 엔지니어링을 연습하는 가이드는 대개 같은 조합을 권한다. Kubernetes는 kind,
분산 처리는 Spark on Kubernetes, S3 대신 MinIO, 스트림은 Kafka나 Redpanda, 로컬 LLM은 Ollama,
그리고 버거울 만큼 큰 공개·생성 데이터. 이 문서는 그 목록 앞에서 DE Arsenal이 어디에 있는지
정리하고, 명령 하나로 실제 Kubernetes 클러스터에서 실제 Spark 잡을 TPC-H 데이터로 돌린 뒤 DuckDB
결과와 맞춰 보는 랩을 제공한다.

## DE Arsenal은 어디까지 하나

| 영역 | 흔한 로컬 도구 | 실무 대응 | DE Arsenal 현재 |
|---|---|---|---|
| Kubernetes | kind, minikube | EKS, GKE | Ballista가 kubeconfig로 닿는 어느 클러스터에든 제출한다. 랩은 kind를 쓴다. |
| 분산 처리 | Spark on Kubernetes | Databricks, EMR | Ballista가 portable Gladius 변환을 Spark에서 실행하고 Iceberg에 커밋한다. CI가 매일 밤 kind에서 돌린다. |
| 객체 스토리지 | MinIO | S3, GCS | Ballista staging과 Parquet 입력은 S3 호환 스토리지 어디든. Pugio는 `s3://`, `gs://`에 Parquet을 쓴다. |
| 테이블 포맷 | Iceberg REST 카탈로그 | Glue, Polaris, Unity | Ballista run 하나당 run id 태그가 붙은 Iceberg 스냅샷 하나. |
| 공개 대용량 데이터 | NYC 택시 | — | [실데이터 실험](11-real-data-experiments.md)에서 NYC 택시 1,970만 행. |
| 벤치마크 데이터 | TPC-H, TPC-DS 생성기 | — | 이 랩: `tpchgen-cli`로 원하는 scale factor의 TPC-H `lineitem`. |
| 스트리밍 수집 | Kafka(KRaft), Redpanda | Confluent, Kinesis | Hasta가 Kafka/Redpanda 토픽, REST cursor API, Postgres outbox를 마이크로배치로 읽는다. offset은 Hasta 체크포인트에 둔다([Hasta README](../packages/hasta/README.md#kafka-and-redpanda)). [스트리밍 실습](streaming-lab.ko.md)은 따릉이 피드를 Redpanda와 Hasta로 Iceberg에 넣고 Spark로 집계한다. |
| 로컬 LLM | Ollama, llama.cpp, vLLM | 상용 API | Augur: `AUGUR_LOCAL_BASE_URL=http://localhost:11434/v1`로 Ollama를 쓴다. |
| 벡터 DB | Qdrant, Milvus | Pinecone | 범위 밖. |

## 실행

Docker, `kubectl`, `kind`, `uv`, Java 17이 필요하다(Spark 클라이언트가 내 컴퓨터에서
`spark-submit`을 실행한다). Mac이라면 `brew install kind kubectl openjdk@17`과 Docker Desktop,
OrbStack, colima 중 하나. 기본 설정(executor 2개 x 2 GB, driver 1 GB, MinIO, 카탈로그)에는 Docker
메모리를 8 GB 이상 주거나, `--executors 1 --executor-memory 1g`를 붙인다.

```bash
packages/ballista/lab/lab.sh up        # kind 클러스터, worker 이미지, MinIO, Iceberg REST
packages/ballista/lab/lab.sh run 1     # TPC-H SF1: 약 600만 행
packages/ballista/lab/lab.sh run 10    # SF10: 약 6,000만 행, Parquet 2.5 GB
packages/ballista/lab/lab.sh down      # 클러스터 삭제
```

`run`이 하는 일:

1. `tpchgen-cli`로 TPC-H `lineitem`을 만든다(한 번만, `.lab/tpch/`에).
2. Parquet 파일을 MinIO의 `s3://lake/tpch/sf<N>/lineitem/`에 올린다.
3. [`transform.yaml`](../packages/ballista/lab/transform.yaml)을 `gladius run`으로 DuckDB에서 돌린다.
4. 같은 단계를 `ballista run`으로 Spark on Kubernetes에서 돌린다. 올린 Parquet을 목록
   fingerprint로 고정해 읽고 Iceberg 테이블로 커밋한다.
5. 두 출력에서 TPC-H Q1을 계산해 모든 그룹과 합계를 비교한다.

두 엔진이 다르면 exit 1로 끝나고, 시간과 Q1 표를 `.lab/results/sf<N>.json`에 남긴다.

이미 있는 클러스터(minikube, Docker Desktop, OrbStack, k3s)를 쓰려면
`LAB_CLUSTER=current packages/ballista/lab/lab.sh up`. Ballista·Gladius 코드를 바꿨다면
`LAB_REBUILD=1`로 worker 이미지를 다시 만든다.

## 결과

4 vCPU(Xeon 2.3 GHz), RAM 15 GB Linux VM에서 각 1회. k3s 1.33(Docker 런타임), Spark 3.5.3,
executor 2개 x 1코어 x 2 GB. 변환은 출고된 주문 품목만 남기고 `disc_price`, `charge`를 계산해
9개 컬럼을 고른다.

| 규모 | 입력 Parquet | 출력 행 | DuckDB | Spark on Kubernetes | Q1 DuckDB vs Spark |
|---|---:|---:|---:|---:|---|
| SF0.1 | 20 MB | 591,856 | 0.4초 | 35.5초 | 일치 |
| SF1 | 232 MB | 5,916,591 | 1.4초 | 50.0초 (driver pod 35.0초) | 일치 |
| SF10 | 2,555 MB | 59,142,609 | 10.1초 | 104.7초 | 일치 |

Spark 시간은 `ballista run`부터 Iceberg 스냅샷 커밋까지라서 pod 스케줄링, JVM 기동, manifest·proof
쓰기가 들어 있다. SF1의 Q1 결과는 공개된 TPC-H 정답과 같다(예: `A|F 37734107.00 56586554400.73`).

읽는 법: 한 대에서는 DuckDB가 10~90배 빠르고, 그게 맞다. Spark는 데이터가 한 대를 넘을 때에야
본전을 뽑는 조정 비용을 낸다. 이 랩이 보여 주는 건 다른 쪽이다. 같은 YAML이 두 엔진에서 같은 Q1
답을 낸다. 그래서 변환을 노트북에서 EKS나 EMR로 옮겨도 바뀌는 건 실행 위치지 계산 결과가 아니다.

## 랩이 찾은 것

- **worker 이미지가 `s3://` Parquet 입력을 읽지 못했다.** Ballista는 Parquet을 Hadoop S3A로
  읽는데 이미지에 `hadoop-aws` jar가 없어서, Parquet 입력 run은 전부 `S3AFileSystem` 클래스
  없음으로 실패했을 것이다. 매일 밤 CI는 Iceberg 입력만 써서 이 경로를 밟지 않았다. 이제 이미지에
  `hadoop-aws` 3.3.4와 짝이 맞는 AWS SDK 번들이 들어가고, CI가 기존 e2e 뒤에 SF0.1 랩을 돌린다.
- **S3A 설정은 ConfigMap으로 넣는다.** Ballista 프로필은 `spark.sql.*`, `spark.driver.*`,
  `spark.executor.*`, `spark.kubernetes.*` 키만 받으므로, 랩은 `spark.kubernetes.hadoop.configMapName`과
  [`hadoop-conf.yaml`](../packages/ballista/lab/hadoop-conf.yaml)로 S3A endpoint를 지정한다. 자격
  증명은 pod 환경변수에 그대로 둔다.
- **두 엔진의 decimal 폭이 다르다.** `l_extendedprice * (1 - l_discount)`는 DuckDB에서
  `DECIMAL(18,4)`, Spark에서 `DECIMAL(32,4)`이고 `charge`는 `DECIMAL(18,6)`과 `DECIMAL(38,6)`이다. 값과
  합계는 같지만 스키마를 검사하는 쪽은 다른 타입을 본다. [08-limits.md](08-limits.md) 참고.
- **k3s와 Rancher Desktop은 클라이언트 인증서를 EC 키로 서명한다.** Spark 클라이언트의 Kubernetes
  라이브러리는 BouncyCastle이 있어야 이를 읽는다. `lab.sh up`이 로컬 Spark 클라이언트에 그 jar를
  넣는다.
