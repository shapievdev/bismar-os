# Architecture Decision Records

Формат: контекст → решение → почему не альтернатива → последствия.
ADR 0001–0013 приняты 19.10.2026 при проектировании окружения, 0014–0015 — 20.10.2026.

| № | Решение | Статус |
|---|---|---|
| [0001](0001-dagster-vs-airflow.md) | Dagster вместо Airflow | Принято |
| [0002](0002-openmetadata-vs-datahub.md) | OpenMetadata вместо DataHub | Принято |
| [0003](0003-qdrant-vs-milvus.md) | Qdrant вместо Milvus | Принято |
| [0004](0004-victoriametrics-vs-prometheus.md) | VictoriaMetrics вместо Prometheus | Принято |
| [0005](0005-lakekeeper-vs-polaris.md) | Lakekeeper вместо Apache Polaris | Принято |
| [0006](0006-connectrpc.md) | ConnectRPC вместо grpc-go + gRPC-Web | Принято |
| [0007](0007-seaweedfs-instead-of-minio.md) | SeaweedFS вместо MinIO | Принято |
| [0008](0008-glitchtip-instead-of-sentry.md) | GlitchTip локально вместо self-hosted Sentry | Принято |
| [0009](0009-cloudberry-vs-arenadata.md) | Apache Cloudberry локально, Arenadata DB для прода | Принято |
| [0010](0010-istio-ambient-vs-sidecar.md) | Istio в режиме ambient | Принято |
| [0011](0011-protobuf-events-avro-cdc.md) | Protobuf для бизнес-событий, Avro для CDC | Принято |
| [0012](0012-citus-cdc-outbox.md) | Локальная outbox-таблица в Citus | Принято |
| [0013](0013-flink-version-pinning.md) | Flink 2.2.1 вместо 2.3.0 | Принято |
| [0014](0014-agent-proposals-human-gate.md) | Одобрение действий агента человеком — на Temporal, а не в промпте | Принято |
| [0015](0015-kind-shares-compose-network.md) | Узлы kind в сети compose вместо дублирования stateful-части | Принято |
