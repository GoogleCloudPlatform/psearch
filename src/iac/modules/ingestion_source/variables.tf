# 
# Copyright 2025 Google LLC
# 
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
# 
#     https://www.apache.org/licenses/LICENSE-2.0
# 
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

variable "project_id" {
  description = "The ID of the project where resources will be created"
  type        = string
}

variable "region" {
  description = "The region where resources will be created"
  type        = string
}

variable "service_account_email" {
  description = "The service account email to be used by Cloud Build and Cloud Run"
  type        = string
}

variable "cpu_limit" {
  description = "CPU limit for the Cloud Run service"
  type        = string
  default     = "2.0"
}

variable "memory_limit" {
  description = "Memory limit for the Cloud Run service"
  type        = string
  default     = "4Gi"
}

variable "min_instances" {
  description = "Minimum number of instances for the Cloud Run service"
  type        = number
  default     = 1
}

variable "max_instances" {
  description = "Maximum number of instances for the Cloud Run service"
  type        = number
  default     = 10
}

variable "timeout_seconds" {
  description = "Timeout in seconds for the Cloud Run service"
  type        = number
  default     = 300 # 5 minutes timeout
}

variable "invoker_members" {
  description = "Explicit IAM principals granted roles/run.invoker on ingestion-source-service (defaults to none)"
  type        = list(string)
  default     = []

  validation {
    condition     = !contains(var.invoker_members, "allUsers") && !contains(var.invoker_members, "allAuthenticatedUsers")
    error_message = "Public principals (allUsers, allAuthenticatedUsers) are not permitted on ingestion-source-service."
  }
}

variable "ingress" {
  description = "Cloud Run ingress traffic setting for ingestion-source-service"
  type        = string
  default     = "INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER"

  validation {
    condition     = contains(["INGRESS_TRAFFIC_INTERNAL_ONLY", "INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER", "INGRESS_TRAFFIC_ALL"], var.ingress)
    error_message = "ingress must be one of INGRESS_TRAFFIC_INTERNAL_ONLY, INGRESS_TRAFFIC_INTERNAL_LOAD_BALANCER, or INGRESS_TRAFFIC_ALL."
  }
}

variable "ingestion_auth_audience" {
  description = "Expected OIDC token audience for ingestion-source-service Bearer authentication"
  type        = string
  default     = ""
}

variable "ingestion_allowed_principals" {
  description = "Comma-separated allowlist of authenticated email principals allowed to call ingestion-source-service"
  type        = string
  default     = ""
}

variable "ingestion_allowed_domains" {
  description = "Comma-separated allowlist of Google Workspace domains allowed to call ingestion-source-service"
  type        = string
  default     = ""
}

variable "allowed_origins" {
  description = "Comma-separated CORS allowed origins for ingestion-source-service"
  type        = string
  default     = ""
}

variable "max_upload_size_bytes" {
  description = "Maximum allowed upload payload size in bytes (defaults to 50 MiB)"
  type        = number
  default     = 52428800
}

variable "ingestion_allowed_datasets" {
  description = "Comma-separated allowlist of BigQuery dataset IDs permitted for ingestion_source operations and SQL dry-run validation (defaults to psearch_raw,psearch)"
  type        = string
  default     = "psearch_raw,psearch"

  validation {
    condition     = length(trimspace(var.ingestion_allowed_datasets)) > 0 && alltrue([for ds in split(",", var.ingestion_allowed_datasets) : can(regex("^[A-Za-z0-9_]{1,1024}$", trimspace(ds)))])
    error_message = "ingestion_allowed_datasets must be a non-empty comma-separated list of valid BigQuery dataset IDs (no wildcards)."
  }
}
