locals {
  name = "${var.project}-${var.environment}"
}

data "aws_caller_identity" "current" {}

resource "random_id" "suffix" {
  byte_length = 3
}

# ---------------------------------------------------------------------------
# Encryption key for all lakehouse data
# ---------------------------------------------------------------------------
resource "aws_kms_key" "lakehouse" {
  description             = "${local.name} lakehouse data key"
  deletion_window_in_days = 10
  enable_key_rotation     = true
}

resource "aws_kms_alias" "lakehouse" {
  name          = "alias/${local.name}"
  target_key_id = aws_kms_key.lakehouse.key_id
}

# ---------------------------------------------------------------------------
# S3: lakehouse (bronze / silver / gold / checkpoints / code) + Athena results
# ---------------------------------------------------------------------------
resource "aws_s3_bucket" "lakehouse" {
  bucket = "${local.name}-data-${random_id.suffix.hex}"
}

resource "aws_s3_bucket" "athena_results" {
  bucket        = "${local.name}-athena-${random_id.suffix.hex}"
  force_destroy = true
}

resource "aws_s3_bucket_versioning" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "this" {
  for_each = {
    lakehouse = aws_s3_bucket.lakehouse.id
    athena    = aws_s3_bucket.athena_results.id
  }
  bucket = each.value

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.lakehouse.arn
    }
    bucket_key_enabled = true
  }
}

resource "aws_s3_bucket_public_access_block" "this" {
  for_each = {
    lakehouse = aws_s3_bucket.lakehouse.id
    athena    = aws_s3_bucket.athena_results.id
  }
  bucket                  = each.value
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "lakehouse" {
  bucket = aws_s3_bucket.lakehouse.id

  rule {
    id     = "bronze-to-ia"
    status = "Enabled"
    filter {
      prefix = "bronze/"
    }
    transition {
      days          = var.bronze_ia_transition_days
      storage_class = "STANDARD_IA"
    }
  }

  rule {
    id     = "expire-old-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }
}

# ---------------------------------------------------------------------------
# Glue Data Catalog + Athena
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_database" "layers" {
  for_each    = toset(["bronze", "silver", "gold"])
  name        = replace("lakehouse_${each.key}", "-", "_")
  description = "${each.key} layer of ${local.name}"
}

resource "aws_athena_workgroup" "analytics" {
  name          = "${local.name}-analytics"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = 10737418240 # 10 GB guardrail

    result_configuration {
      output_location = "s3://${aws_s3_bucket.athena_results.bucket}/results/"
      encryption_configuration {
        encryption_option = "SSE_KMS"
        kms_key_arn       = aws_kms_key.lakehouse.arn
      }
    }
  }
}

# ---------------------------------------------------------------------------
# EMR Serverless: runs the Spark jobs
# ---------------------------------------------------------------------------
resource "aws_emrserverless_application" "spark" {
  name          = "${local.name}-spark"
  release_label = var.emr_release
  type          = "SPARK"

  maximum_capacity {
    cpu    = "32 vCPU"
    memory = "128 GB"
  }

  auto_start_configuration {
    enabled = true
  }

  auto_stop_configuration {
    enabled              = true
    idle_timeout_minutes = 15
  }
}

data "aws_iam_policy_document" "emr_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["emr-serverless.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "emr_job" {
  name               = "${local.name}-emr-job"
  assume_role_policy = data.aws_iam_policy_document.emr_assume.json
}

data "aws_iam_policy_document" "emr_job" {
  statement {
    sid     = "LakehouseData"
    actions = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation"]
    resources = [
      aws_s3_bucket.lakehouse.arn,
      "${aws_s3_bucket.lakehouse.arn}/*",
    ]
  }

  statement {
    sid       = "Kms"
    actions   = ["kms:Decrypt", "kms:Encrypt", "kms:GenerateDataKey*", "kms:DescribeKey"]
    resources = [aws_kms_key.lakehouse.arn]
  }

  statement {
    sid = "GlueCatalog"
    actions = [
      "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables",
      "glue:CreateTable", "glue:UpdateTable", "glue:GetPartitions", "glue:BatchCreatePartition",
    ]
    resources = [
      "arn:aws:glue:${var.region}:${data.aws_caller_identity.current.account_id}:catalog",
      "arn:aws:glue:${var.region}:${data.aws_caller_identity.current.account_id}:database/lakehouse_*",
      "arn:aws:glue:${var.region}:${data.aws_caller_identity.current.account_id}:table/lakehouse_*/*",
    ]
  }

  dynamic "statement" {
    for_each = var.enable_msk ? [1] : []
    content {
      sid       = "MskRead"
      actions   = ["kafka-cluster:Connect", "kafka-cluster:DescribeTopic", "kafka-cluster:ReadData", "kafka-cluster:DescribeGroup", "kafka-cluster:AlterGroup"]
      resources = ["*"]
    }
  }
}

resource "aws_iam_role_policy" "emr_job" {
  role   = aws_iam_role.emr_job.id
  policy = data.aws_iam_policy_document.emr_job.json
}

# ---------------------------------------------------------------------------
# Optional: MSK Serverless (managed Kafka)
# ---------------------------------------------------------------------------
resource "aws_msk_serverless_cluster" "events" {
  count        = var.enable_msk ? 1 : 0
  cluster_name = "${local.name}-events"

  vpc_config {
    subnet_ids         = var.msk_subnet_ids
    security_group_ids = var.msk_security_group_ids
  }

  client_authentication {
    sasl {
      iam {
        enabled = true
      }
    }
  }
}
