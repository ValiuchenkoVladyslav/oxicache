{{- define "oxicache.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 40 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 40 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{- define "oxicache.selector" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "oxicache.labels" -}}
{{ include "oxicache.selector" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{- define "oxicache.tokenSecret" -}}
{{- .Values.token.existingSecret | default (include "oxicache.fullname" .) -}}
{{- end -}}

{{/* The name of a zone as Kubernetes takes it in an object's name. */}}
{{- define "oxicache.zoneSlug" -}}
{{- . | lower | replace "." "-" | replace "_" "-" | replace ":" "-" | replace "/" "-" | trimAll "-" -}}
{{- end -}}
