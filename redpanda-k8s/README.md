# Redpanda Kubernetes Helm Chart

This Helm chart deploys Redpanda Community Edition on Kubernetes with Kafka 4.x API compatibility.

## Prerequisites

- Kubernetes 1.19+
- Helm 3.0+
- Persistent Volume provisioner support in the underlying infrastructure

## Installation

1. Add the chart repository (if using a repository):
```bash
helm repo add redpanda-k8s ./redpanda-k8s
helm repo update
```

2. Install the chart:
```bash
helm install my-redpanda redpanda-k8s/redpanda-k8s
```

3. Or install directly from the chart directory:
```bash
helm install my-redpanda ./redpanda-k8s
```

## Configuration

The following table lists the configurable parameters and their default values:

| Parameter | Description | Default |
|-----------|-------------|---------|
| `image.repository` | Redpanda image repository | `redpandadata/redpanda` |
| `image.tag` | Redpanda image tag | `latest` |
| `statefulset.replicas` | Number of Redpanda brokers | `3` |
| `resources.requests.cpu` | CPU request per broker | `1000m` |
| `resources.requests.memory` | Memory request per broker | `2Gi` |
| `storage.persistentVolume.size` | Storage size per broker | `100Gi` |
| `config.cluster.kafka_api_version` | Kafka API version compatibility | `4.0` |

## Uninstallation

To uninstall the chart:

```bash
helm uninstall my-redpanda
```

## Kafka 4.x Compatibility

This chart configures Redpanda with Kafka 4.x API compatibility, including:
- Transaction support
- Idempotent producer support
- Compatible protocol versions

## High Availability

The chart deploys 3 broker replicas by default with:
- Pod anti-affinity rules to distribute brokers across nodes
- Persistent storage for data durability
- Automatic failover capabilities

## Monitoring and Observability

This chart includes comprehensive monitoring and observability features:

### Prometheus Metrics

Enable Prometheus metrics collection:

```yaml
monitoring:
  enabled: true
  serviceMonitor:
    enabled: true
    interval: 30s
    scrapeTimeout: 10s
```

### Grafana Dashboards

Enable Grafana dashboard provisioning:

```yaml
monitoring:
  grafana:
    enabled: true
    dashboards:
      enabled: true
      labels:
        grafana_dashboard: "1"
```

### Alerting Rules

Configure Prometheus alerting rules:

```yaml
monitoring:
  prometheusRule:
    enabled: true
    alerts:
      brokerDown:
        enabled: true
      highLatency:
        enabled: true
        threshold: 100  # milliseconds
      diskUsage:
        enabled: true
        threshold: 85   # percentage
```

### Key Metrics

The following metrics are exposed:

- **Cluster Health**: `up`, broker availability, cluster size
- **Performance**: Request rate, latency percentiles, throughput
- **Resources**: CPU, memory, disk usage
- **Kafka Metrics**: Topics, partitions, under-replicated partitions

### Monitoring Configuration

| Parameter | Description | Default |
|-----------|-------------|---------|
| `monitoring.enabled` | Enable monitoring features | `true` |
| `monitoring.serviceMonitor.enabled` | Create ServiceMonitor for Prometheus | `true` |
| `monitoring.serviceMonitor.interval` | Scrape interval | `30s` |
| `monitoring.grafana.enabled` | Enable Grafana dashboard | `true` |
| `monitoring.prometheusRule.enabled` | Create alerting rules | `true` |
| `monitoring.prometheusRule.alerts.brokerDown.enabled` | Alert on broker down | `true` |
| `monitoring.prometheusRule.alerts.highLatency.threshold` | Latency alert threshold (ms) | `100` |
| `monitoring.prometheusRule.alerts.diskUsage.threshold` | Disk usage alert threshold (%) | `85` |

### Accessing Metrics

Metrics are exposed on the admin port (9644) at the `/metrics` endpoint:

```bash
# Port forward to access metrics locally
kubectl port-forward svc/my-redpanda 9644:9644

# Access metrics
curl http://localhost:9644/metrics
```