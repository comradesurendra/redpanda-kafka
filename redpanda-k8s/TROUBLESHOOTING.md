# Redpanda Kubernetes Troubleshooting Guide

This guide provides solutions for common issues encountered when deploying and operating Redpanda on Kubernetes.

## Table of Contents

- [General Troubleshooting](#general-troubleshooting)
- [Deployment Issues](#deployment-issues)
- [Pod Issues](#pod-issues)
- [Storage Issues](#storage-issues)
- [Network Issues](#network-issues)
- [Performance Issues](#performance-issues)
- [Dashboard Issues](#dashboard-issues)
- [Monitoring Issues](#monitoring-issues)
- [Security Issues](#security-issues)
- [Recovery Procedures](#recovery-procedures)

## General Troubleshooting

### Quick Diagnostic Commands

```bash
# Check overall cluster status
kubectl get all -n redpanda

# Check pod logs
kubectl logs -n redpanda -l app.kubernetes.io/name=redpanda --tail=100

# Check events
kubectl get events -n redpanda --sort-by='.lastTimestamp'

# Run comprehensive validation
./scripts/e2e-validation.sh

# Check resource usage
kubectl top pods -n redpanda
kubectl top nodes
```

### Common Environment Variables

```bash
export NAMESPACE=redpanda
export RELEASE_NAME=redpanda
export POD_NAME=$(kubectl get pods -n $NAMESPACE -l app.kubernetes.io/name=redpanda -o jsonpath='{.items[0].metadata.name}')
```

## Deployment Issues

### Helm Deployment Fails

**Symptoms:**
- `helm upgrade --install` command fails
- Error messages about invalid values or missing resources

**Diagnosis:**
```bash
# Validate Helm chart
helm lint redpanda-k8s/

# Test template rendering
helm template redpanda-test redpanda-k8s/ --dry-run --debug

# Check values
helm get values $RELEASE_NAME -n $NAMESPACE
```

**Solutions:**

1. **Invalid Values:**
   ```bash
   # Check values syntax
   helm template redpanda-test redpanda-k8s/ --values values.yaml --dry-run
   
   # Fix common issues
   # - Ensure proper YAML indentation
   # - Check boolean values (true/false, not True/False)
   # - Verify resource format (e.g., "1Gi", "1000m")
   ```

2. **Missing Dependencies:**
   ```bash
   # Update Helm repositories
   helm repo update
   
   # Check if CRDs are installed (for monitoring)
   kubectl get crd | grep -E "(servicemonitors|prometheusrules)"
   ```

3. **Insufficient Permissions:**
   ```bash
   # Check RBAC permissions
   kubectl auth can-i create statefulsets --namespace=$NAMESPACE
   kubectl auth can-i create persistentvolumeclaims --namespace=$NAMESPACE
   ```

### Pre-flight Check Failures

**Symptoms:**
- Deployment script fails during pre-flight checks
- Insufficient resources error

**Solutions:**

1. **Insufficient CPU/Memory:**
   ```bash
   # Check node resources
   kubectl describe nodes
   
   # Reduce resource requirements in values.yaml
   resources:
     requests:
       cpu: 500m      # Reduced from 1000m
       memory: 1Gi    # Reduced from 2Gi
   ```

2. **No Storage Class:**
   ```bash
   # List available storage classes
   kubectl get storageclass
   
   # Set specific storage class or disable persistent storage
   storage:
     persistentVolume:
       storageClass: "standard"  # or "local-path", etc.
   ```

## Pod Issues

### Pods Not Starting

**Symptoms:**
- Pods stuck in `Pending`, `ContainerCreating`, or `CrashLoopBackOff` state

**Diagnosis:**
```bash
# Check pod status and events
kubectl describe pods -n $NAMESPACE -l app.kubernetes.io/name=redpanda

# Check pod logs
kubectl logs -n $NAMESPACE $POD_NAME --previous
```

**Solutions:**

1. **Resource Constraints:**
   ```bash
   # Check if nodes have sufficient resources
   kubectl top nodes
   
   # Check resource quotas
   kubectl describe resourcequota -n $NAMESPACE
   
   # Reduce resource requests
   resources:
     requests:
       cpu: 500m
       memory: 1Gi
   ```

2. **Image Pull Issues:**
   ```bash
   # Check image pull policy and repository
   image:
     repository: redpandadata/redpanda
     tag: "v23.2.15"
     pullPolicy: IfNotPresent
   
   # Test image pull manually
   kubectl run test-pod --image=redpandadata/redpanda:v23.2.15 --rm -it --restart=Never
   ```

3. **Storage Issues:**
   ```bash
   # Check PVC status
   kubectl get pvc -n $NAMESPACE
   
   # Check storage class
   kubectl get storageclass
   
   # Describe PVC for more details
   kubectl describe pvc -n $NAMESPACE
   ```

### Pods Crashing

**Symptoms:**
- Pods restart frequently
- `CrashLoopBackOff` status

**Diagnosis:**
```bash
# Check crash logs
kubectl logs -n $NAMESPACE $POD_NAME --previous

# Check resource usage
kubectl top pods -n $NAMESPACE

# Check liveness/readiness probes
kubectl describe pod -n $NAMESPACE $POD_NAME
```

**Solutions:**

1. **Memory Issues:**
   ```bash
   # Increase memory limits
   resources:
     limits:
       memory: 4Gi  # Increased from 2Gi
   
   # Check for OOMKilled events
   kubectl get events -n $NAMESPACE | grep OOMKilled
   ```

2. **Configuration Issues:**
   ```bash
   # Check Redpanda configuration
   kubectl exec -n $NAMESPACE $POD_NAME -- cat /etc/redpanda/redpanda.yaml
   
   # Validate configuration
   kubectl exec -n $NAMESPACE $POD_NAME -- rpk redpanda config --config /etc/redpanda/redpanda.yaml
   ```

## Storage Issues

### PVC Not Binding

**Symptoms:**
- PVCs stuck in `Pending` state
- No persistent volumes available

**Diagnosis:**
```bash
# Check PVC status
kubectl get pvc -n $NAMESPACE

# Check available PVs
kubectl get pv

# Check storage class
kubectl describe storageclass
```

**Solutions:**

1. **No Storage Class:**
   ```bash
   # Install local-path provisioner for testing
   kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/v0.0.24/deploy/local-path-storage.yaml
   
   # Set as default
   kubectl patch storageclass local-path -p '{"metadata": {"annotations":{"storageclass.kubernetes.io/is-default-class":"true"}}}'
   ```

2. **Insufficient Storage:**
   ```bash
   # Check node disk space
   kubectl get nodes -o wide
   
   # Reduce storage requirements
   storage:
     persistentVolume:
       size: 50Gi  # Reduced from 100Gi
   ```

### Data Corruption

**Symptoms:**
- Redpanda fails to start with data corruption errors
- Log segments are corrupted

**Solutions:**

1. **Restore from Backup:**
   ```bash
   # If backups are available
   ./scripts/backup-restore.sh restore --backup-name latest
   ```

2. **Reset Data (DESTRUCTIVE):**
   ```bash
   # WARNING: This will delete all data
   kubectl delete statefulset -n $NAMESPACE $RELEASE_NAME
   kubectl delete pvc -n $NAMESPACE -l app.kubernetes.io/name=redpanda
   
   # Redeploy
   helm upgrade --install $RELEASE_NAME redpanda-k8s/ -n $NAMESPACE
   ```

## Network Issues

### Service Discovery Problems

**Symptoms:**
- Brokers cannot discover each other
- Clients cannot connect to brokers

**Diagnosis:**
```bash
# Check services
kubectl get svc -n $NAMESPACE

# Check endpoints
kubectl get endpoints -n $NAMESPACE

# Test DNS resolution
kubectl exec -n $NAMESPACE $POD_NAME -- nslookup redpanda-headless
```

**Solutions:**

1. **DNS Issues:**
   ```bash
   # Check CoreDNS
   kubectl get pods -n kube-system -l k8s-app=kube-dns
   
   # Test DNS from pod
   kubectl exec -n $NAMESPACE $POD_NAME -- nslookup kubernetes.default.svc.cluster.local
   ```

2. **Network Policies:**
   ```bash
   # Check if network policies are blocking traffic
   kubectl get networkpolicy -n $NAMESPACE
   
   # Temporarily disable network policies
   networkPolicy:
     enabled: false
   ```

### Client Connection Issues

**Symptoms:**
- Kafka clients cannot connect
- Connection timeouts

**Diagnosis:**
```bash
# Test connectivity from within cluster
kubectl exec -n $NAMESPACE $POD_NAME -- rpk cluster info --brokers localhost:9092

# Check service ports
kubectl get svc -n $NAMESPACE $RELEASE_NAME -o yaml
```

**Solutions:**

1. **Port Configuration:**
   ```bash
   # Ensure correct ports are exposed
   service:
     ports:
       kafka: 9092
       admin: 9644
       rpc: 33145
   ```

2. **External Access:**
   ```bash
   # For external access, use LoadBalancer or NodePort
   service:
     type: LoadBalancer  # or NodePort
   
   # Or use port-forward for testing
   kubectl port-forward -n $NAMESPACE svc/$RELEASE_NAME 9092:9092
   ```

## Performance Issues

### High Latency

**Symptoms:**
- Slow message production/consumption
- High request latency in metrics

**Diagnosis:**
```bash
# Check resource usage
kubectl top pods -n $NAMESPACE

# Check Redpanda metrics
kubectl exec -n $NAMESPACE $POD_NAME -- curl -s http://localhost:9644/metrics | grep latency

# Check cluster health
kubectl exec -n $NAMESPACE $POD_NAME -- rpk cluster health --brokers localhost:9092
```

**Solutions:**

1. **Resource Scaling:**
   ```bash
   # Increase CPU/memory
   resources:
     requests:
       cpu: 2000m
       memory: 4Gi
     limits:
       cpu: 4000m
       memory: 8Gi
   ```

2. **Storage Performance:**
   ```bash
   # Use faster storage class
   storage:
     persistentVolume:
       storageClass: "fast-ssd"
   ```

3. **Configuration Tuning:**
   ```bash
   # Optimize Redpanda configuration
   config:
     cluster:
       log_segment_size: 1073741824  # 1GB
       log_retention_ms: 604800000   # 7 days
   ```

### Low Throughput

**Symptoms:**
- Low message throughput
- Underutilized resources

**Solutions:**

1. **Increase Parallelism:**
   ```bash
   # Increase replica count
   statefulset:
     replicas: 5
   
   # Increase partition count for topics
   kubectl exec -n $NAMESPACE $POD_NAME -- rpk topic create high-throughput-topic --partitions 12 --replicas 3
   ```

2. **Batch Configuration:**
   ```bash
   # Optimize batching in clients
   # Producer: batch.size, linger.ms
   # Consumer: fetch.min.bytes, fetch.max.wait.ms
   ```

## Dashboard Issues

### Dashboard Not Accessible

**Symptoms:**
- Cannot access dashboard web interface
- Dashboard pods not running

**Diagnosis:**
```bash
# Check if dashboard is enabled
helm get values $RELEASE_NAME -n $NAMESPACE | grep -A 10 dashboard

# Check dashboard pods
kubectl get pods -n $NAMESPACE -l app.kubernetes.io/component=dashboard

# Check dashboard service
kubectl get svc -n $NAMESPACE $RELEASE_NAME-dashboard
```

**Solutions:**

1. **Enable Dashboard:**
   ```bash
   # Enable in values.yaml
   dashboard:
     enabled: true
   
   # Upgrade release
   helm upgrade $RELEASE_NAME redpanda-k8s/ -n $NAMESPACE --values values.yaml
   ```

2. **Access Dashboard:**
   ```bash
   # Use access script
   ./scripts/access-dashboard.sh
   
   # Or manual port-forward
   kubectl port-forward -n $NAMESPACE svc/$RELEASE_NAME-dashboard 8080:8080
   ```

### Dashboard Connection Issues

**Symptoms:**
- Dashboard loads but shows connection errors
- Cannot connect to Redpanda cluster

**Diagnosis:**
```bash
# Check dashboard logs
kubectl logs -n $NAMESPACE -l app.kubernetes.io/component=dashboard

# Check dashboard configuration
kubectl get configmap -n $NAMESPACE $RELEASE_NAME-dashboard-config -o yaml
```

**Solutions:**

1. **Configuration Issues:**
   ```bash
   # Verify broker addresses in dashboard config
   # Should point to headless service
   kafka:
     brokers:
       - redpanda-0.redpanda-headless.redpanda.svc.cluster.local:9092
   ```

2. **Authentication Issues:**
   ```bash
   # If SASL is enabled, ensure credentials are correct
   auth:
     enabled: true
     sasl:
       enabled: true
       superuser:
         username: admin
         password: "correct-password"
   ```

### Dashboard Performance Issues

**Symptoms:**
- Slow dashboard loading
- Timeouts when browsing topics

**Solutions:**

1. **Increase Resources:**
   ```bash
   dashboard:
     resources:
       requests:
         cpu: 200m
         memory: 256Mi
       limits:
         cpu: 1000m
         memory: 1Gi
   ```

2. **Scale Dashboard:**
   ```bash
   dashboard:
     replicas: 2  # Multiple replicas for better performance
   ```

## Monitoring Issues

### Metrics Not Available

**Symptoms:**
- Prometheus not scraping metrics
- Grafana dashboards show no data

**Diagnosis:**
```bash
# Check ServiceMonitor
kubectl get servicemonitor -n $NAMESPACE

# Check Prometheus targets
# Access Prometheus UI and check targets

# Test metrics endpoint
kubectl exec -n $NAMESPACE $POD_NAME -- curl -s http://localhost:9644/metrics
```

**Solutions:**

1. **Enable Monitoring:**
   ```bash
   monitoring:
     enabled: true
     serviceMonitor:
       enabled: true
   ```

2. **Check Prometheus Operator:**
   ```bash
   # Ensure Prometheus Operator is installed
   kubectl get crd | grep servicemonitor
   
   # Check Prometheus configuration
   kubectl get prometheus -A
   ```

### Alerts Not Firing

**Symptoms:**
- No alerts despite issues
- AlertManager not receiving alerts

**Solutions:**

1. **Enable PrometheusRule:**
   ```bash
   monitoring:
     prometheusRule:
       enabled: true
   ```

2. **Check Alert Rules:**
   ```bash
   kubectl get prometheusrule -n $NAMESPACE $RELEASE_NAME -o yaml
   ```

## Security Issues

### Authentication Failures

**Symptoms:**
- Clients cannot authenticate
- SASL authentication errors

**Diagnosis:**
```bash
# Check auth configuration
helm get values $RELEASE_NAME -n $NAMESPACE | grep -A 10 auth

# Check secrets
kubectl get secrets -n $NAMESPACE | grep auth

# Test authentication
kubectl exec -n $NAMESPACE $POD_NAME -- rpk cluster info --brokers localhost:9092 --user admin --password admin-password
```

**Solutions:**

1. **Verify Credentials:**
   ```bash
   # Check secret contents
   kubectl get secret -n $NAMESPACE $RELEASE_NAME-auth -o yaml
   
   # Update password if needed
   kubectl create secret generic $RELEASE_NAME-auth \
     --from-literal=admin-password=new-password \
     --dry-run=client -o yaml | kubectl apply -f -
   ```

2. **SASL Configuration:**
   ```bash
   auth:
     enabled: true
     sasl:
       enabled: true
       mechanism: SCRAM-SHA-256
   ```

### TLS Issues

**Symptoms:**
- TLS handshake failures
- Certificate errors

**Solutions:**

1. **Check Certificates:**
   ```bash
   # Verify TLS secret
   kubectl get secret -n $NAMESPACE $RELEASE_NAME-tls -o yaml
   
   # Check certificate validity
   kubectl get secret -n $NAMESPACE $RELEASE_NAME-tls -o jsonpath='{.data.tls\.crt}' | base64 -d | openssl x509 -text -noout
   ```

2. **Generate New Certificates:**
   ```bash
   # Generate self-signed certificates for testing
   openssl req -x509 -newkey rsa:4096 -keyout tls.key -out tls.crt -days 365 -nodes -subj "/CN=redpanda"
   
   # Create secret
   kubectl create secret tls $RELEASE_NAME-tls --cert=tls.crt --key=tls.key -n $NAMESPACE
   ```

## Recovery Procedures

### Complete Cluster Recovery

**When to use:** Total cluster failure, data corruption

**Steps:**

1. **Backup Current State:**
   ```bash
   # Export current configuration
   helm get values $RELEASE_NAME -n $NAMESPACE > backup-values.yaml
   kubectl get pvc -n $NAMESPACE -o yaml > backup-pvcs.yaml
   ```

2. **Clean Deployment:**
   ```bash
   # Delete StatefulSet (keeps PVCs)
   kubectl delete statefulset -n $NAMESPACE $RELEASE_NAME
   
   # If data is corrupted, delete PVCs too
   kubectl delete pvc -n $NAMESPACE -l app.kubernetes.io/name=redpanda
   ```

3. **Redeploy:**
   ```bash
   helm upgrade --install $RELEASE_NAME redpanda-k8s/ -n $NAMESPACE --values backup-values.yaml
   ```

### Rolling Restart

**When to use:** Configuration changes, memory leaks

```bash
# Rolling restart of StatefulSet
kubectl rollout restart statefulset -n $NAMESPACE $RELEASE_NAME

# Check rollout status
kubectl rollout status statefulset -n $NAMESPACE $RELEASE_NAME
```

### Single Pod Recovery

**When to use:** Single broker failure

```bash
# Delete specific pod (will be recreated)
kubectl delete pod -n $NAMESPACE redpanda-0

# Wait for pod to be ready
kubectl wait --for=condition=ready pod -n $NAMESPACE redpanda-0 --timeout=300s
```

### Data Recovery from Backup

**When to use:** Data loss, corruption

```bash
# If backup system is configured
./scripts/backup-restore.sh restore --backup-name latest

# Verify data integrity
kubectl exec -n $NAMESPACE $POD_NAME -- rpk cluster health --brokers localhost:9092
```

## Getting Additional Help

### Collecting Diagnostic Information

```bash
# Create diagnostic bundle
mkdir redpanda-diagnostics
cd redpanda-diagnostics

# Collect basic information
kubectl get all -n $NAMESPACE > resources.yaml
kubectl describe pods -n $NAMESPACE > pod-descriptions.txt
kubectl get events -n $NAMESPACE --sort-by='.lastTimestamp' > events.txt

# Collect logs
kubectl logs -n $NAMESPACE -l app.kubernetes.io/name=redpanda --tail=1000 > redpanda-logs.txt
kubectl logs -n $NAMESPACE -l app.kubernetes.io/component=dashboard --tail=1000 > dashboard-logs.txt

# Collect configuration
helm get values $RELEASE_NAME -n $NAMESPACE > helm-values.yaml
helm get manifest $RELEASE_NAME -n $NAMESPACE > helm-manifest.yaml

# Create archive
cd ..
tar -czf redpanda-diagnostics.tar.gz redpanda-diagnostics/
```

### Useful Resources

- **Redpanda Documentation:** https://docs.redpanda.com/
- **Kubernetes Documentation:** https://kubernetes.io/docs/
- **Helm Documentation:** https://helm.sh/docs/
- **Redpanda Community:** https://redpanda.com/slack

### Support Contacts

For production issues:
1. Check this troubleshooting guide
2. Run diagnostic scripts: `./scripts/e2e-validation.sh`
3. Collect diagnostic information (see above)
4. Contact platform team with diagnostic bundle