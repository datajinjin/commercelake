variable "region" {
  type    = string
  default = "ap-northeast-2"
}

variable "project" {
  type    = string
  default = "commercelake"
}

variable "environment" {
  type    = string
  default = "prod"
}

variable "vpc_id" {
  type        = string
  description = "Existing VPC for RDS and MSK."
}

variable "vpc_cidr" {
  type        = string
  description = "CIDR allowed to reach RDS/MSK inside the VPC."
}

variable "private_subnet_ids" {
  type        = list(string)
  description = "Private subnets, one per AZ (MSK broker count = number of subnets)."
}

variable "db_username" {
  type    = string
  default = "commerce_admin"
}

variable "msk_instance_type" {
  type    = string
  default = "kafka.m7g.large"
}

variable "kafka_version" {
  type    = string
  default = "3.6.0"
}

variable "analyst_principal_arns" {
  type        = list(string)
  description = "IAM principals allowed to assume the analyst (Gold read-only) role."
  default     = []
}
