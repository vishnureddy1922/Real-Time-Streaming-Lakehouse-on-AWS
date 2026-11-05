variable "project" {
  type    = string
  default = "streaming-lakehouse"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "bronze_ia_transition_days" {
  description = "Move raw bronze objects to S3 Standard-IA after this many days."
  type        = number
  default     = 30
}

variable "emr_release" {
  type    = string
  default = "emr-7.2.0"
}

variable "enable_msk" {
  description = "Create an MSK Serverless cluster. Off by default because it is billed hourly."
  type        = bool
  default     = false
}

variable "msk_subnet_ids" {
  description = "Private subnets for MSK Serverless (required when enable_msk = true)."
  type        = list(string)
  default     = []
}

variable "msk_security_group_ids" {
  type    = list(string)
  default = []
}
