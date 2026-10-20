{{/*
Имя сервиса и метки.

Имя берётся из nameOverride или из имени релиза: Argo CD создаёт
релиз с именем сервиса, поэтому в обычном случае override не нужен.
*/}}
{{- define "go-service.name" -}}
{{- default .Release.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "go-service.labels" -}}
app.kubernetes.io/name: {{ include "go-service.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: bismar-ai-os
{{- end -}}

{{- define "go-service.selectorLabels" -}}
app.kubernetes.io/name: {{ include "go-service.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "go-service.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "go-service.name" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
Полный образ. Тег обязателен: пустой тег — это ошибка рендеринга,
а не повод подставить latest (правило 2 ТЗ).
*/}}
{{- define "go-service.image" -}}
{{- if not .Values.image.tag -}}
{{- fail (printf "image.tag обязателен для %s: тег latest запрещён, а пустой тег означал бы его" (include "go-service.name" .)) -}}
{{- end -}}
{{ .Values.image.repository }}:{{ .Values.image.tag }}
{{- end -}}
