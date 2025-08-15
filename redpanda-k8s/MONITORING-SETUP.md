# Redpanda Monitoring Setup Guide

This guide helps you set up monitoring for your Redpanda deployment on Kubernetes.

## Common Issue: Missing Prometheus Operator CRDs

### Error Message
```
Error: INSTALLATION FAILED: unable to build kubernetes objects from release manifest: 
[resource mapping not found for name: "my-redpanda-redpanda-k8s" namespace: "default" from "": 
no matches for kind "PrometheusRule" in version "monitoring.coreos.com/v1"
ensure CRDs are installed first, resource mapping not found for name: "my-redpanda-redpanda-k8s" 
namespace: "default" from "": no matches for kind "ServiceMonitor" in version "monitoring.coreos.com/v1"
ensure CRDs are installed first]
```

### Root Cause
The Redpanda Helm chart includes monitoring resources (`PrometheusRule` and `ServiceMonitor`) that require the Prometheus Operator to be installed in your cluster. These Custom Resource Definitions (CRDs) are not available by default in Kubernetes.

## Solutions

### Solution 1: Quick Fix - Deploy Without Monitoring

Use the provided values file that disables monitoring:

```bash
# Deploy Redpanda without monitoring
helm install my-redpanda ./redpanda-k8s -f values-no-monitoring.yaml

# Or use the automated deployment script (it will auto-detect and disable monitoring)
./scripts/automated-deployment.sh
```

### Solution 2: Install Prometheus Operator First (Recommended)

Install the Prometheus Operator to enable full monitoring capabilities:

```bash
# Install Prometheus Operator
./scripts/install-prometheus-operator.sh

# Then deploy Redpanda with monitoring enabled
helm install my-redpanda ./redpanda-k8s
```

### Solution 3: Manual Prometheus Operator Installation

If you prefer to install manually:

```bash
# Add Prometheus Community Helm repository
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo update

# Create monitoring namespace
kubectl create namespace monitoring

# Install kube-prometheus-stack (includes Prometheus Operator)
helm install prometheus-operator prometheus-community/kube-prometheus-stack \
  --namespace monitoring \
  --set prometheus.prometheusSpec.serviceMonitorSelectorNilUsesHelmValues=false \
  --set prometheus.prometheusSpec.ruleSelectorNilUsesHelmValues=false
```

### Solution 4: Disable Monitoring in Existing Values

Edit your `values.yaml` file to disable monitoring:

```yaml
monitoring:
  enabled: false
  serviceMonitor:
    enabled: false
  grafana:
    enabled: false
  prometheusRule:
    enabled: false
```

## Monitoring Components

### What Gets Installed with Prometheus Operator

The `kube-prometheus-stack` includes:

1. **Prometheus Operator** - Manages Prometheus instances
2. **Prometheus** - Metrics collection and storage
3. **Grafana** - Visualization dashboards
4. **AlertManager** - Alert routing and management
5. **Node Exporter** - Node-level metrics
6. **kube-state-metrics** - Kubernetes object metrics

### Redpanda Monitoring Features

When monitoring is enabled, Redpanda provides:

1. **ServiceMonitor** - Automatic Prometheus scraping configuration
2. **PrometheusRule** - Pre-configured alerting rules
3. **Grafana Dashboard** - Redpanda-specific dashboards
4. **Metrics Endpoint** - Redpanda metrics at `/metrics`

## Accessing Monitoring UIs

After installing Prometheus Operator:

### Prometheus UI
```bash
kubectl port-forward -n monitoring svc/prometheus-operator-kube-prom-prometheus 9090:9090
# Access: http://localhost:9090
```

### Grafana UI
```bash
kubectl port-forward -n monitoring svc/prometheus-operator-grafana 3000:80
# Access: http://localhost:3000
# Default credentials: admin / prom-operator
```

### AlertManager UI
```bash
kubectl port-forward -n monitoring svc/prometheus-operator-kube-prom-alertmanager 9093:9093
# Access: http://localhost:9093
```

## Monitoring Configuration

### Custom Monitoring Configuration

You can customize monitoring in your `values.yaml`:

```yaml
monitoring:
  enabled: true
  serviceMonitor:
    enabled: true
    interval: 30s
    scrapeTimeout: 10s
    labels:
      release: prometheus-operator
  prometheusRule:
    enabled: true
    alerts:
      brokerDown:
        enabled: true
        threshold: 1
      highLatency:
        enabled: true
        threshold: 100  # milliseconds
      diskUsage:
        enabled: true
        threshold: 85   # percentage
```

### Grafana Dashboard Configuration

```yaml
monitoring:
  grafana:
    enabled: true
    dashboards:
      enabled: true
      labels:
        grafana_dashboard: "1"
```

## Troubleshooting

### Check if CRDs are Installed

```bash
# Check for Prometheus Operator CRDs
kubectl get crd | grep monitoring.coreos.com

# Should show:
# prometheusrules.monitoring.coreos.com
# servicemonitors.monitoring.coreos.com
# podmonitors.monitoring.coreos.com
```

### Check Prometheus Operator Status

```bash
# Check Prometheus Operator pods
kubectl get pods -n monitoring -l app.kubernetes.io/name=kube-prometheus-stack-operator

# Check Prometheus instance
kubectl get prometheus -n monitoring

# Check ServiceMonitors
kubectl get servicemonitor -A
```

### Verify Redpanda Metrics

```bash
# Port-forward to Redpanda metrics endpoint
kubectl port-forward -n redpanda svc/redpanda 9644:9644

# Check metrics endpoint
curl http://localhost:9644/metrics
```

### Common Issues and Solutions

#### Issue: ServiceMonitor not being scraped

**Solution**: Ensure ServiceMonitor labels match Prometheus configuration:

```yaml
monitoring:
  serviceMonitor:
    labels:
      release: prometheus-operator  # Must match Prometheus serviceMonitorSelector
```

#### Issue: Grafana dashboard not appearing

**Solution**: Check dashboard labels:

```yaml
monitoring:
  grafana:
    dashboards:
      labels:
        grafana_dashboard: "1"  # Must match Grafana sidecar label selector
```

#### Issue: Alerts not firing

**Solution**: Verify PrometheusRule is loaded:

```bash
# Check if PrometheusRule is created
kubectl get prometheusrule -A

# Check Prometheus rules
kubectl port-forward -n monitoring svc/prometheus-operator-kube-prom-prometheus 9090:9090
# Go to http://localhost:9090/rules
```

## Best Practices

### 1. Resource Planning

Prometheus Operator components require additional resources:

```yaml
# Recommended minimum resources for monitoring namespace
# Prometheus: 2 CPU, 4Gi memory
# Grafana: 100m CPU, 128Mi memory
# AlertManager: 100m CPU, 128Mi memory
```

### 2. Storage Configuration

Configure persistent storage for Prometheus:

```yaml
# In kube-prometheus-stack values
prometheus:
  prometheusSpec:
    storageSpec:
      volumeClaimTemplate:
        spec:
          storageClassName: fast-ssd
          accessModes: ["ReadWriteOnce"]
          resources:
            requests:
              storage: 50Gi
```

### 3. Retention Policies

Configure appropriate retention:

```yaml
prometheus:
  prometheusSpec:
    retention: 15d
    retentionSize: 45GB
```

### 4. Security Considerations

- Use RBAC for Prometheus access
- Configure network policies
- Enable TLS for metrics endpoints
- Secure Grafana with proper authentication

## Migration from Non-Monitored to Monitored

If you deployed without monitoring and want to enable it:

```bash
# 1. Install Prometheus Operator
./scripts/install-prometheus-operator.sh

# 2. Upgrade Redpanda deployment with monitoring enabled
helm upgrade my-redpanda ./redpanda-k8s --set monitoring.enabled=true

# 3. Verify monitoring is working
kubectl get servicemonitor -A
kubectl get prometheusrule -A
```

## Support

For additional help:

1. Check the [Prometheus Operator documentation](https://prometheus-operator.dev/)
2. Review [Redpanda monitoring documentation](https://docs.redpanda.com/docs/manage/monitoring/)
3. Use the troubleshooting scripts in `./scripts/`
4. Check generated reports in `/tmp/` after running deployment scripts