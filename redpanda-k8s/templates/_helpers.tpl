{{/*
Expand the name of the chart.
*/}}
{{- define "redpanda-k8s.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this (by the DNS naming spec).
If release name contains chart name it will be used as a full name.
*/}}
{{- define "redpanda-k8s.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "redpanda-k8s.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "redpanda-k8s.labels" -}}
helm.sh/chart: {{ include "redpanda-k8s.chart" . }}
{{ include "redpanda-k8s.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- with .Values.labels }}
{{ toYaml . }}
{{- end }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "redpanda-k8s.selectorLabels" -}}
app.kubernetes.io/name: {{ include "redpanda-k8s.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use
*/}}
{{- define "redpanda-k8s.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "redpanda-k8s.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Validate security configuration
*/}}
{{- define "redpanda-k8s.validateSecurity" -}}
{{- if and .Values.auth.sasl.enabled (not .Values.auth.enabled) }}
{{- fail "auth.enabled must be true when auth.sasl.enabled is true" }}
{{- end }}
{{- if and .Values.tls.kafka.enabled (not .Values.tls.enabled) }}
{{- fail "tls.enabled must be true when tls.kafka.enabled is true" }}
{{- end }}
{{- if and .Values.tls.admin.enabled (not .Values.tls.enabled) }}
{{- fail "tls.enabled must be true when tls.admin.enabled is true" }}
{{- end }}
{{- if and .Values.tls.rpc.enabled (not .Values.tls.enabled) }}
{{- fail "tls.enabled must be true when tls.rpc.enabled is true" }}
{{- end }}
{{- if and .Values.auth.sasl.enabled (not .Values.auth.sasl.superuser.username) }}
{{- fail "auth.sasl.superuser.username is required when SASL is enabled" }}
{{- end }}
{{- end }}

{{/*
Generate Redpanda configuration
*/}}
{{- define "redpanda-k8s.config" -}}
redpanda:
  data_directory: /var/lib/redpanda/data
  seed_servers:
    {{- range $i := until (int .Values.statefulset.replicas) }}
    - host:
        address: {{ include "redpanda-k8s.fullname" $ }}-{{ $i }}.{{ include "redpanda-k8s.fullname" $ }}-headless.{{ $.Release.Namespace }}.svc.cluster.local
        port: {{ $.Values.service.ports.rpc }}
    {{- end }}
  kafka_api:
    - name: internal
      address: 0.0.0.0
      port: {{ .Values.service.ports.kafka }}
      {{- if .Values.auth.sasl.enabled }}
      authentication_method: sasl
      {{- end }}
      {{- if .Values.tls.kafka.enabled }}
      tls:
        enabled: true
        cert_file: /etc/tls/kafka/{{ .Values.tls.kafka.cert.certFile }}
        key_file: /etc/tls/kafka/{{ .Values.tls.kafka.cert.keyFile }}
        {{- if .Values.tls.kafka.cert.caFile }}
        truststore_file: /etc/tls/kafka/{{ .Values.tls.kafka.cert.caFile }}
        {{- end }}
        require_client_auth: {{ .Values.tls.kafka.requireClientAuth }}
      {{- end }}
  admin:
    - name: internal
      address: 0.0.0.0
      port: {{ .Values.service.ports.admin }}
      {{- if .Values.auth.sasl.enabled }}
      authentication_method: sasl
      {{- end }}
      {{- if .Values.tls.admin.enabled }}
      tls:
        enabled: true
        cert_file: /etc/tls/admin/{{ .Values.tls.admin.cert.certFile }}
        key_file: /etc/tls/admin/{{ .Values.tls.admin.cert.keyFile }}
        {{- if .Values.tls.admin.cert.caFile }}
        truststore_file: /etc/tls/admin/{{ .Values.tls.admin.cert.caFile }}
        {{- end }}
        require_client_auth: {{ .Values.tls.admin.requireClientAuth }}
      {{- end }}
  rpc_server:
    address: 0.0.0.0
    port: {{ .Values.service.ports.rpc }}
    {{- if .Values.tls.rpc.enabled }}
    tls:
      enabled: true
      cert_file: /etc/tls/rpc/{{ .Values.tls.rpc.cert.certFile }}
      key_file: /etc/tls/rpc/{{ .Values.tls.rpc.cert.keyFile }}
      {{- if .Values.tls.rpc.cert.caFile }}
      truststore_file: /etc/tls/rpc/{{ .Values.tls.rpc.cert.caFile }}
      {{- end }}
    {{- end }}
  {{- if .Values.monitoring.enabled }}
  # Prometheus metrics configuration
  metrics_reporter:
    enabled: true
    address: 0.0.0.0
    port: {{ .Values.service.ports.metrics | default 9644 }}
    # Enable detailed metrics
    metrics_disabled: []
  {{- end }}
  {{- if .Values.auth.sasl.enabled }}
  # SASL configuration
  superusers:
    - {{ .Values.auth.sasl.superuser.username }}
  {{- end }}
  # Kafka 4.x compatibility configuration
  kafka_api_version: {{ .Values.config.cluster.kafka_api_version | default "4.0" | quote }}
  enable_transactions: {{ .Values.config.cluster.enable_transactions | default true }}
  enable_idempotence: {{ .Values.config.cluster.enable_idempotence | default true }}
  # Transaction coordinator configuration for Kafka 4.x
  transaction_coordinator_replication: {{ .Values.config.cluster.transaction_coordinator_replication | default 3 }}
  transaction_coordinator_partitions: {{ .Values.config.cluster.transaction_coordinator_partitions | default 50 }}
  # Consumer group coordinator configuration
  group_initial_rebalance_delay: {{ .Values.config.cluster.group_initial_rebalance_delay | default "3s" | quote }}
  group_new_member_join_timeout: {{ .Values.config.cluster.group_new_member_join_timeout | default "5s" | quote }}
  # Kafka 4.x protocol features
  enable_kraft: {{ .Values.config.cluster.enable_kraft | default false }}
  kraft_mode: {{ .Values.config.cluster.kraft_mode | default false }}
  # Additional cluster configuration
  {{- with .Values.config.cluster }}
  {{- range $key, $value := . }}
  {{- if not (has $key (list "kafka_api_version" "enable_transactions" "enable_idempotence" "transaction_coordinator_replication" "transaction_coordinator_partitions" "group_initial_rebalance_delay" "group_new_member_join_timeout" "enable_kraft" "kraft_mode")) }}
  {{- if kindIs "string" $value }}
  {{ $key }}: {{ $value | quote }}
  {{- else }}
  {{ $key }}: {{ $value }}
  {{- end }}
  {{- end }}
  {{- end }}
  {{- end }}
rpk:
  kafka_api:
    brokers:
      {{- range $i := until (int .Values.statefulset.replicas) }}
      - {{ include "redpanda-k8s.fullname" $ }}-{{ $i }}.{{ include "redpanda-k8s.fullname" $ }}-headless.{{ $.Release.Namespace }}.svc.cluster.local:{{ $.Values.service.ports.kafka }}
      {{- end }}
  {{- if .Values.auth.sasl.enabled }}
  kafka_api:
    sasl:
      type: {{ .Values.auth.sasl.mechanism | lower | replace "-" "_" }}
      user: {{ .Values.auth.sasl.superuser.username }}
      password: {{ .Values.auth.sasl.superuser.password }}
  {{- end }}
{{- end }}