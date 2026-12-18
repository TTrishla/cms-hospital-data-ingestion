terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

# Credentials come from AWS_PROFILE=cms (Step 1). Nothing secret lives here.
provider "aws" {
  region = var.region
  default_tags {
    tags = { project = "cms-hospital-pipeline" }
  }
}

data "aws_caller_identity" "me" {}

variable "region" {
  type    = string
  default = "us-west-2"
}

variable "alert_email" {
  type        = string
  description = "Where SNS sends alerts. Confirm the email AWS sends you."
}

variable "lambda_timeout" {
  type    = number
  default = 900 # 15 minutes, the Lambda maximum. Lesson 1 sets it to 60 on purpose.
}

locals {
  name    = "cms"
  account = data.aws_caller_identity.me.account_id
  # Bucket names are global, so the account id keeps them unique.
  buckets = {
    bronze    = "${local.name}-bronze-${local.account}"
    silver    = "${local.name}-silver-${local.account}"
    artifacts = "${local.name}-artifacts-${local.account}" # Glue scripts, Athena results
  }
}
