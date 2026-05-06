# AWS MSK Dashboard - Prometheus

## Metrics Ingestion

### Configure kafka_exporter for AWS MSK

This dashboard uses metrics from [danielqsj/kafka_exporter](https://github.com/danielqsj/kafka_exporter), a Prometheus exporter for Apache Kafka metrics compatible with AWS MSK.

```bash
docker run -d -p 9308:9308 \
  danielqsj/kafka-exporter \
  --kafka.server=<your-msk-broker-endpoint>:9092
```

For AWS MSK with IAM authentication, use the MSK-compatible Kafka endpoint (port 9094 for TLS, 9098 for IAM):

```bash
docker run -d -p 9308:9308 \
  danielqsj/kafka-exporter \
  --kafka.server=<broker-endpoint>:9094 \
  --tls.enabled \
  --tls.ca-cert=/path/to/ca-cert
```

### Configure OpenTelemetry Collector

1. Add prometheus receiver to the `receivers:` section:

```yaml
  prometheus:
    config:
      global:
        scrape_interval: 60s
      scrape_configs:
        - job_name: aws-msk
          metrics_path: /metrics
          scheme: http
          static_configs:
            - targets:
              - 127.0.0.1:9308  # kafka_exporter default port
```

2. Add prometheus receiver to the `pipelines:` section:

```yaml
service:
  pipelines:
    metrics/internal:
      receivers: [prometheus]
```

3. Complete Configuration Example

```yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318
  hostmetrics:
    collection_interval: 60s
    scrapers:
      cpu: {}
      disk: {}
      load: {}
      filesystem: {}
      memory: {}
      network: {}
      paging: {}
      process:
        mute_process_name_error: true
        mute_process_exe_error: true
        mute_process_io_error: true
      processes: {}
  prometheus:
    config:
      global:
        scrape_interval: 60s
      scrape_configs:
        - job_name: otel-collector-binary
          static_configs:
            - targets:
              - localhost:8888
        - job_name: aws-msk
          metrics_path: /metrics
          scheme: http
          static_configs:
            - targets:
              - localhost:9308  # kafka_exporter port

processors:
  batch:
    send_batch_size: 1000
    timeout: 10s
  resourcedetection:
    detectors: [env, ec2, system]
    timeout: 2s
    system:
      hostname_sources: [os]
  resource/env:
    attributes:
    - key: deployment.environment
      value: production
      action: upsert

extensions:
  health_check: {}
  zpages: {}

exporters:
  otlp:
    endpoint: "ingest.{region}.signoz.cloud:443"
    tls:
      insecure: false
    headers:
      "signoz-access-token": "your-ingestion-key"
  logging:
    verbosity: normal

service:
  telemetry:
    metrics:
      address: 0.0.0.0:8888
  extensions: [health_check, zpages]
  pipelines:
    metrics:
      receivers: [otlp]
      processors: [resource/env, batch]
      exporters: [otlp]
    metrics/internal:
      receivers: [prometheus, hostmetrics]
      processors: [resource/env, resourcedetection, batch]
      exporters: [otlp]
    traces:
      receivers: [otlp]
      processors: [resource/env, batch]
      exporters: [otlp]
    logs:
      receivers: [otlp]
      processors: [resource/env, batch]
      exporters: [otlp]
```

## Variables

- `{{deployment.environment}}`: Deployment environment (e.g., staging, production)
- `{{region}}`: AWS region where your MSK cluster is located (e.g., us-east-1)
- `{{cluster}}`: MSK cluster job name as configured in the prometheus scrape config
- `{{topic}}`: Kafka topic name (multi-select, all selected by default)
- `{{consumergroup}}`: Consumer group name (multi-select, all selected by default)

## Dashboard Panels

### Cluster Overview (stat panels)
- **Active Brokers**: Total number of active brokers in the MSK cluster
  - Metric: `kafka_brokers`
- **Total Topics**: Count of distinct topics in the cluster
  - Derived from: `kafka_topic_partitions`
- **Under-Replicated Partitions**: Partitions with fewer in-sync replicas than the replication factor. Should always be 0 in a healthy cluster.
  - Metric: `kafka_topic_partition_under_replicated_partition`
- **Total Consumer Group Lag**: Sum of lag across all selected consumer groups and topics
  - Metric: `kafka_consumergroup_lag`

### Topic Metrics
- **Topic Partitions**: Number of partitions per topic
  - Metric: `kafka_topic_partitions`
- **In-Sync Replicas per Partition**: Number of replicas in sync with the leader per partition
  - Metric: `kafka_topic_partition_in_sync_replica`
- **Under-Replicated Partitions per Topic**: Partitions where replicas are lagging behind the leader
  - Metric: `kafka_topic_partition_under_replicated_partition`
- **Partition Preferred Leader**: Whether each partition is led by its preferred (original) broker (1 = yes, 0 = no)
  - Metric: `kafka_topic_partition_leader_is_preferred`
- **Topic Partition Current Offset**: The latest offset position for each partition
  - Metric: `kafka_topic_partition_current_offset`
- **Topic Partition Oldest Offset**: The earliest available offset for each partition (data retention boundary)
  - Metric: `kafka_topic_partition_oldest_offset`
- **Topic Production Rate (msg/s)**: Rate of new messages produced per topic over 5 minutes
  - Derived from: `rate(kafka_topic_partition_current_offset[5m])`
- **Partition Retained Messages**: Messages available in each partition (current minus oldest offset)
  - Derived from: `kafka_topic_partition_current_offset - kafka_topic_partition_oldest_offset`

### Consumer Group Metrics
- **Consumer Group Lag per Partition**: Individual partition lag for each consumer group
  - Metric: `kafka_consumergroup_lag`
- **Consumer Group Lag per Topic**: Aggregated lag per consumer group per topic
  - Derived from: `sum by (consumergroup, topic) (kafka_consumergroup_lag)`
- **Consumer Group Current Offset**: How far each consumer group has read in each partition
  - Metric: `kafka_consumergroup_current_offset`
- **Consumer Group Members**: Number of active consumers in each group (0 indicates a stopped group)
  - Metric: `kafka_consumergroup_members`
- **Consumer Group Consumption Rate (msg/s)**: Messages consumed per second per consumer group
  - Derived from: `rate(kafka_consumergroup_current_offset[5m])`
- **Total Lag per Consumer Group**: Sum of lag across all topics for each consumer group
  - Derived from: `sum by (consumergroup) (kafka_consumergroup_lag)`
- **Consumer Group Lag Change Rate**: Rate of lag growth/shrinkage (positive = falling behind, negative = catching up)
  - Derived from: `rate(kafka_consumergroup_lag[5m])`

### Broker & Replication Health
- **Partition Leaders per Broker**: Number of partitions each broker is leading (helps detect imbalance)
  - Derived from: `count by (leader) (kafka_topic_partition_leader)`
- **Partitions with Non-Preferred Leader**: Count of partitions not led by their preferred broker (should be 0 after rebalance)
  - Derived from: `sum(kafka_topic_partition_leader_is_preferred == 0)`
- **Total Lag per Topic**: Sum of consumer group lag across all groups per topic
  - Derived from: `sum by (topic) (kafka_consumergroup_lag)`
