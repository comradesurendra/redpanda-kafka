# Kafka 4.x Compatibility Configuration

This document describes the Kafka 4.x compatibility configuration for the Redpanda Kubernetes deployment.

## Overview

Redpanda provides native Kafka API compatibility, including support for Kafka 4.x protocol features. This configuration ensures that existing Kafka 4.x applications can seamlessly connect to and interact with Redpanda without modification.

## Key Kafka 4.x Features Supported

### 1. Transaction Support
- **Configuration**: `enable_transactions: true`
- **Description**: Enables exactly-once semantics for producers and consumers
- **Transaction Coordinator**: Configured with replication factor of 3 and 50 partitions

### 2. Idempotent Producers
- **Configuration**: `enable_idempotence: true`
- **Description**: Prevents duplicate messages when producers retry operations
- **Benefits**: Ensures message deduplication at the broker level

### 3. Kafka 4.x Protocol Version
- **Configuration**: `kafka_api_version: "4.0"`
- **Description**: Explicitly sets the Kafka protocol version to 4.0
- **Compatibility**: Ensures full compatibility with Kafka 4.x client libraries

### 4. Consumer Group Coordination
- **Initial Rebalance Delay**: `group_initial_rebalance_delay: "3s"`
- **New Member Join Timeout**: `group_new_member_join_timeout: "5s"`
- **Description**: Optimized settings for consumer group management

## Configuration Files

### Primary Configuration
The main configuration is defined in `values.yaml` under the `config.cluster` section:

```yaml
config:
  cluster:
    # Core Kafka 4.x compatibility
    kafka_api_version: "4.0"
    enable_transactions: true
    enable_idempotence: true
    
    # Transaction coordinator settings
    transaction_coordinator_replication: 3
    transaction_coordinator_partitions: 50
    
    # Consumer group settings
    group_initial_rebalance_delay: "3s"
    group_new_member_join_timeout: "5s"
```

### Kafka 4.x Optimized Values
Use `values-kafka4x.yaml` for a pre-configured setup optimized for Kafka 4.x compatibility:

```bash
helm install redpanda ./redpanda-k8s -f values-kafka4x.yaml
```

## Broker Discovery and Seed Servers

The configuration automatically sets up proper broker discovery:

### Seed Servers
- Configured automatically based on StatefulSet replicas
- Uses headless service for stable network identities
- Format: `{release-name}-{index}.{release-name}-headless.{namespace}.svc.cluster.local`

### RPK Configuration
The `rpk` CLI tool is automatically configured with:
- Broker endpoints for all replicas
- Proper service discovery
- Authentication settings (if enabled)

## Deployment and Validation

### 1. Deploy with Kafka 4.x Configuration
```bash
# Using the optimized values file
helm install redpanda ./redpanda-k8s -f values-kafka4x.yaml

# Or with custom values
helm install redpanda ./redpanda-k8s --set config.cluster.kafka_api_version="4.0"
```

### 2. Validate Configuration
Use the provided validation script:
```bash
./scripts/validate-kafka4x-config.sh
```

This script checks:
- Pod readiness
- ConfigMap configuration
- Kafka API connectivity
- Transaction support
- Broker discovery

### 3. Test Kafka 4.x Features
```bash
# Get a pod name
POD_NAME=$(kubectl get pods -l app.kubernetes.io/name=redpanda-k8s -o jsonpath='{.items[0].metadata.name}')

# Test cluster info
kubectl exec $POD_NAME -- rpk cluster info

# Test topic operations
kubectl exec $POD_NAME -- rpk topic create test-topic --partitions 3 --replicas 3

# Test producer with transactions (requires Kafka client)
kubectl exec $POD_NAME -- rpk topic produce test-topic --key "key1" --value "value1"
```

## Client Configuration

### Java/Scala Clients
```properties
bootstrap.servers=redpanda:9092
enable.idempotence=true
transactional.id=my-transactional-id
acks=all
retries=2147483647
max.in.flight.requests.per.connection=5
```

### Python Clients (kafka-python)
```python
from kafka import KafkaProducer, KafkaConsumer

producer = KafkaProducer(
    bootstrap_servers=['redpanda:9092'],
    enable_idempotence=True,
    transactional_id='my-transactional-id',
    acks='all'
)
```

### Node.js Clients (kafkajs)
```javascript
const kafka = require('kafkajs')

const client = kafka({
  clientId: 'my-app',
  brokers: ['redpanda:9092'],
  idempotent: true,
  transactionTimeout: 30000
})
```

## Performance Tuning for Kafka 4.x

### Producer Settings
```yaml
config:
  cluster:
    producer_batch_max_bytes: 1048576  # 1MB
    producer_linger_ms: 5
```

### Consumer Settings
```yaml
config:
  cluster:
    fetch_max_bytes: 52428800  # 50MB
    fetch_min_bytes: 1
```

### Topic Settings
```yaml
config:
  cluster:
    topic_partitions_per_shard: 1000
    topic_memory_per_partition: 1048576  # 1MB
```

## Monitoring Kafka 4.x Features

### Transaction Metrics
Monitor transaction-related metrics through Prometheus:
- `redpanda_kafka_request_latency_seconds{request_type="txn_offset_commit"}`
- `redpanda_kafka_request_latency_seconds{request_type="add_partitions_to_txn"}`
- `redpanda_kafka_request_latency_seconds{request_type="end_txn"}`

### Producer Metrics
- `redpanda_kafka_request_latency_seconds{request_type="produce"}`
- `redpanda_kafka_request_latency_seconds{request_type="init_producer_id"}`

### Consumer Group Metrics
- `redpanda_kafka_request_latency_seconds{request_type="join_group"}`
- `redpanda_kafka_request_latency_seconds{request_type="sync_group"}`
- `redpanda_kafka_request_latency_seconds{request_type="heartbeat"}`

## Troubleshooting

### Common Issues

#### 1. Transaction Coordinator Not Available
**Symptoms**: Clients receive "Transaction coordinator not available" errors
**Solution**: 
- Verify `enable_transactions: true` in configuration
- Check that transaction coordinator partitions are created
- Ensure sufficient replicas are running

#### 2. Idempotent Producer Errors
**Symptoms**: "Producer attempted to produce with an old epoch" errors
**Solution**:
- Verify `enable_idempotence: true` in configuration
- Check producer configuration for proper idempotence settings
- Ensure producer ID is properly initialized

#### 3. Consumer Group Rebalancing Issues
**Symptoms**: Frequent rebalancing or slow consumer group formation
**Solution**:
- Adjust `group_initial_rebalance_delay` and `group_new_member_join_timeout`
- Check consumer configuration for proper session timeouts
- Monitor consumer group metrics

### Debugging Commands
```bash
# Check cluster configuration
kubectl exec $POD_NAME -- rpk cluster config get

# Check topic configuration
kubectl exec $POD_NAME -- rpk topic describe test-topic

# Check consumer groups
kubectl exec $POD_NAME -- rpk group list

# Check transaction state
kubectl exec $POD_NAME -- rpk topic list | grep __transaction
```

## Migration from Kafka

When migrating from Apache Kafka to Redpanda:

1. **Backup existing data** (if needed)
2. **Update client configurations** to point to Redpanda brokers
3. **Verify transaction IDs** are properly configured
4. **Test idempotent producers** with your specific workload
5. **Monitor performance** and adjust settings as needed

## Security Considerations

When enabling Kafka 4.x features with security:

### SASL Authentication
```yaml
auth:
  enabled: true
  sasl:
    enabled: true
    mechanism: SCRAM-SHA-256
```

### TLS Encryption
```yaml
tls:
  enabled: true
  kafka:
    enabled: true
```

## References

- [Redpanda Documentation](https://docs.redpanda.com/)
- [Kafka 4.x Protocol Documentation](https://kafka.apache.org/protocol.html)
- [Redpanda Kafka Compatibility](https://docs.redpanda.com/docs/reference/kafka-compatibility/)