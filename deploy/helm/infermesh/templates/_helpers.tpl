{{- define "infermesh.namespace" -}}
{{- .Values.global.namespace | default .Release.Namespace -}}
{{- end -}}

{{- define "infermesh.labels" -}}
app.kubernetes.io/part-of: infermesh
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{- define "infermesh.gatewayImage" -}}
{{- if .Values.image.gateway -}}
{{ .Values.image.gateway }}
{{- else -}}
{{ .Values.image.registry }}/gateway:{{ .Values.image.tag }}
{{- end -}}
{{- end -}}

{{- define "infermesh.controlPlaneImage" -}}
{{- if .Values.image.controlPlane -}}
{{ .Values.image.controlPlane }}
{{- else -}}
{{ .Values.image.registry }}/control-plane:{{ .Values.image.tag }}
{{- end -}}
{{- end -}}

{{- define "infermesh.workerImage" -}}
{{- if .Values.worker.image -}}
{{ .Values.worker.image }}
{{- else -}}
{{ .Values.image.registry }}/mock-worker:{{ .Values.image.tag }}
{{- end -}}
{{- end -}}

{{- define "infermesh.coordinationPrefix" -}}
{{ .Values.global.coordinationKeyPrefix | default "infermesh:" }}
{{- end -}}
