# Redpanda Kubernetes Deployment Guide

This guide provides comprehensive instructions for deploying Redpanda Community Edition on Kubernetes with Kafka 4.x API compatibility.

## Table of Contents

- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [Configuration](#configuration)
- [Deployment](#deployment)
- [Validation](#validation)
- [Monitoring](#monitoring)
- [Security](#security)
- [Troubleshooting](#troubleshooting)
- [CI/CD Pipeline](#cicd-pipeline)

## Prerequisites

### Required Tools

- **kubectl** (v1.25+): Kubernetes command-line tool
- **Helm** (v3.10+): Kubernetes package manager
- **jq**: JSON processor for validation scripts

### Cluster Requirements

- **Kubernetes**: v1.25 or later
- **Nodes**: Minimum 3 worker nodes
- **CPU**: 6+ cores total (2 cores per Redpanda broker)
- **Memory**: 12+ GB total (4 GB per Redpanda broker)
- **Storage**: 300+ GB total (100 GB per Redpanda broker)
- **Storage Class**: Dynamic provisioning recommended

### Network Requirements

- **Pod-to-Pod Communication**: Enabled
- **DNS Resolution**: CoreDNS or equivalent
- **Port Access**: 9092 (Kafka), 9644 (Admin), 33145 (RPC)

## Quick Start

### 1. Clone and Navigate

```bash
git clone <repository-url>
cd redpanda-k8s
```

### 2. Deploy with Default Configuration

```bash
# Deploy to default namespace
./scripts/deploy.sh

# Deploy to custom namespace
./scripts/deploy.sh --namespace redpanda-prod --release redpanda-prod
```

### 3. Validate Deployment

```bash
# Run comprehensive validation
./scripts/e2e-validation.sh

# Check pod status
kubectl get pods -n redpanda

# Check services
kubectl get services -n redpanda
```

## Configuration

### Environment-Specific Values

The chart includes pre-configured values for different environments:

- **`values.yaml`**: Base configuration
- **`values-staging.yaml`**: Staging environment (reduced resources)
- **`values-production.yaml`**: Production environment (enhanced security, performance)

### Key Configuration Options

#### Resource Configuration

```yaml
resources:
  requests:
    cpu: 1000m      # Minimum CPU
    memory: 2Gi     # Minimum memory
  limits:
    cpu: 2000m      # Maximum CPU
    memory: 4Gi     # Maximum memory
```

#### Storage Configuration

```yaml
storage:
  persistentVolume:
    enabled: true
    size: 100Gi
    storageClass: "fast-ssd"  # Use high-performance storage
```

#### Kafka Compatibility

```yaml
config:
  cluster:
    kafka_api_version: "4.0"
    enable_transactions: true
    enable_idempotence: true
```

#### High Availability

```yaml
statefulset:
  replicas: 3  # Minimum for HA

affinity:
  podAntiAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      - labelSelector:
          matchExpressions:
            - key: app.kubernetes.io/name
              operator: In
              values: [redpanda]
        topologyKey: kubernetes.io/hostname
```

## Deployment

### Standard Deployment

```bash
# Deploy with default values
helm upgrade --install redpanda ./redpanda-k8s \
  --namespace redpanda \
  --create-namespace \
  --wait \
  --timeout 600s
```

### Environment-Specific Deployment

```bash
# Staging deployment
helm upgrade --install redpanda-staging ./redpanda-k8s \
  --namespace redpanda-staging \
  --create-namespace \
  --values values-staging.yaml \
  --wait

# Production deployment
helm upgrade --install redpanda ./redpanda-k8s \
  --namespace redpanda \
  --create-namespace \
  --values values-production.yaml \
  --wait
```

### Custom Configuration

```bash
# Deploy with custom values
helm upgrade --install redpanda ./redpanda-k8s \
  --namespace redpanda \
  --create-namespace \
  --set statefulset.replicas=5 \
  --set resources.requests.cpu=2000m \
  --set storage.persistentVolume.size=200Gi \
  --wait
```

### Dry Run

```bash
# Test deployment without applying
./scripts/deploy.sh --dry-run

# Or with Helm directly
helm upgrade --install redpanda ./redpanda-k8s \
  --namespace redpanda \
  --create-namespace \
  --dry-run
```

## Validation

### Automated Validation

```bash
# Run comprehensive end-to-end validation
./scripts/e2e-validation.sh

# Run specific validation scripts
./scripts/health-check.sh
./scripts/kafka-compatibility-tests.sh
```

### Manual Validation

#### Check Pod Status

```bash
kubectl get pods -n redpanda
kubectl describe pods -n redpanda
```

#### Check Cluster Health

```bash
# Get a pod name
POD_NAME=$(kubectl get pods -n redpanda -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')

# Check cluster info
kubectl exec -n redpanda $POD_NAME -- rpk cluster info --brokers localhost:9092

# Check broker status
kubectl exec -n redpanda $POD_NAME -- rpk cluster health --brokers localhost:9092
```

#### Test Kafka Operations

```bash
# Create a test topic
kubectl exec -n redpanda $POD_NAME -- rpk topic create test-topic --brokers localhost:9092

# Produce messages
echo "Hello Redpanda" | kubectl exec -i -n redpanda $POD_NAME -- rpk topic produce test-topic --brokers localhost:9092

# Consume messages
kubectl exec -n redpanda $POD_NAME -- rpk topic consume test-topic --brokers localhost:9092 --num 1

# Clean up
kubectl exec -n redpanda $POD_NAME -- rpk topic delete test-topic --brokers localhost:9092
```

## Monitoring

### Prometheus Integration

The chart automatically configures Prometheus monitoring:

```yaml
monitoring:
  enabled: true
  serviceMonitor:
    enabled: true
    interval: 30s
```

### Grafana Dashboards

Pre-configured dashboards are included:

- **Cluster Overview**: Broker status, throughput, latency
- **Resource Usage**: CPU, memory, disk utilization
- **Kafka Metrics**: Topic, partition, consumer group metrics

### Alerting Rules

Key alerts are configured:

- **Broker Down**: When brokers become unavailable
- **High Latency**: When request latency exceeds thresholds
- **Disk Usage**: When storage usage is high
- **Memory/CPU Usage**: When resource usage is high

### Accessing Metrics

```bash
# Port-forward to access metrics directly
kubectl port-forward -n redpanda svc/redpanda 9644:9644

# Access metrics endpoint
curl http://localhost:9644/metrics
```

### Web Dashboard (Redpanda Console)

The deployment includes a web dashboard (Redpanda Console) for easy cluster management:

```bash
# Access dashboard via port-forward
./scripts/access-dashboard.sh

# Access dashboard with custom port
./scripts/access-dashboard.sh --port 8081

# Show dashboard information only
./scripts/access-dashboard.sh --info-only
```

**Dashboard Features:**
- Cluster overview and broker status
- Topic management and message browsing
- Consumer group monitoring
- Performance metrics visualization
- Configuration management
- Real-time cluster health monitoring

**Dashboard Configuration:**

```yaml
dashboard:
  enabled: true
  replicas: 1
  
  service:
    type: ClusterIP  # or NodePort, LoadBalancer
    port: 8080
  
  ingress:
    enabled: true
    hosts:
      - host: redpanda-console.local
        paths:
          - path: /
            pathType: Prefix
```

## Security

### Authentication (SASL/SCRAM)

Enable authentication in production:

```yaml
auth:
  enabled: true
  sasl:
    enabled: true
    mechanism: SCRAM-SHA-256
    superuser:
      username: admin
      password: "secure-password"
```

### TLS Encryption

Enable TLS for secure communication:

```yaml
tls:
  enabled: true
  kafka:
    enabled: true
    requireClientAuth: true
  admin:
    enabled: true
  rpc:
    enabled: true
```

### Network Policies

Restrict network access:

```yaml
networkPolicy:
  enabled: true
  ingress:
    allowedNamespaces:
      - application-namespace
    allowedCIDRs:
      - "10.0.0.0/8"
```

## Troubleshooting

### Common Issues

#### Pods Not Starting

```bash
# Check pod events
kubectl describe pods -n redpanda

# Check logs
kubectl logs -n redpanda -l app.kubernetes.io/name=redpanda --tail=100

# Check resource constraints
kubectl top pods -n redpanda
kubectl describe nodes
```

#### Storage Issues

```bash
# Check PVC status
kubectl get pvc -n redpanda

# Check storage class
kubectl get storageclass

# Check available storage
kubectl describe pv
```

#### Network Connectivity

```bash
# Test service connectivity
kubectl exec -n redpanda $POD_NAME -- nc -zv redpanda 9092

# Check service endpoints
kubectl get endpoints -n redpanda

# Test DNS resolution
kubectl exec -n redpanda $POD_NAME -- nslookup redpanda-headless
```

### Performance Issues

#### High Latency

```bash
# Check broker metrics
kubectl exec -n redpanda $POD_NAME -- rpk cluster info --brokers localhost:9092

# Check resource usage
kubectl top pods -n redpanda

# Review configuration
helm get values redpanda -n redpanda
```

#### Low Throughput

```bash
# Check partition distribution
kubectl exec -n redpanda $POD_NAME -- rpk topic list --brokers localhost:9092

# Check consumer lag
kubectl exec -n redpanda $POD_NAME -- rpk group list --brokers localhost:9092

# Review resource limits
kubectl describe pods -n redpanda
```

### Recovery Procedures

#### Broker Recovery

```bash
# Restart a specific pod
kubectl delete pod -n redpanda redpanda-0

# Rolling restart all pods
kubectl rollout restart statefulset -n redpanda redpanda
```

#### Data Recovery

```bash
# Check data integrity
kubectl exec -n redpanda $POD_NAME -- rpk cluster health --brokers localhost:9092

# Restore from backup (if configured)
./scripts/backup-restore.sh restore
```

## CI/CD Pipeline

### GitHub Actions

The repository includes a comprehensive CI/CD pipeline (`.github/workflows/deploy-redpanda.yml`) that:

1. **Validates** Helm charts and Kubernetes manifests
2. **Tests** deployment in a kind cluster
3. **Deploys** to staging environment automatically
4. **Deploys** to production with manual approval
5. **Validates** deployment with comprehensive tests

### Pipeline Configuration

#### Required Secrets

- `KUBE_CONFIG_STAGING`: Base64-encoded kubeconfig for staging
- `KUBE_CONFIG_PRODUCTION`: Base64-encoded kubeconfig for production

#### Environment Variables

```yaml
env:
  HELM_VERSION: '3.12.0'
  KUBECTL_VERSION: '1.27.0'
```

#### Triggering Deployments

```bash
# Automatic deployment to staging (develop branch)
git push origin develop

# Automatic deployment to production (main branch)
git push origin main

# Manual deployment
gh workflow run deploy-redpanda.yml -f environment=staging -f dry_run=false
```

### Local Development

```bash
# Validate charts locally
helm lint redpanda-k8s/
helm template redpanda-test redpanda-k8s/ --dry-run

# Test with kind cluster
kind create cluster --name redpanda-test
./scripts/deploy.sh --namespace redpanda-test
./scripts/e2e-validation.sh --namespace redpanda-test
```

## Support

### Getting Help

1. **Check logs**: `kubectl logs -n redpanda -l app.kubernetes.io/name=redpanda`
2. **Run diagnostics**: `./scripts/e2e-validation.sh`
3. **Review documentation**: This guide and inline comments
4. **Check monitoring**: Grafana dashboards and Prometheus alerts

### Useful Commands

```bash
# Get cluster status
kubectl get all -n redpanda

# Check Helm release
helm status redpanda -n redpanda

# View configuration
helm get values redpanda -n redpanda

# Check resource usage
kubectl top pods -n redpanda
kubectl top nodes
```