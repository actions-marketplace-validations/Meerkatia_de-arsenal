# Streaming lab

Seoul public feeds (따릉이, 실시간 상권현황, 시영주차장) → Redpanda → Hasta → Iceberg (local
catalog or R2 Data Catalog) → Spark, checked through fons and Libra, with a daily push to
Databricks. `./lab.sh all` runs it end to end. Guide:
[docs/streaming-lab.md](../../docs/streaming-lab.md) ([한국어](../../docs/streaming-lab.ko.md)).
