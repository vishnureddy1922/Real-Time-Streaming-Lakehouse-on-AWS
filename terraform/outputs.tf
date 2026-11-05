output "lakehouse_bucket" {
  value = aws_s3_bucket.lakehouse.bucket
}

output "lakehouse_root" {
  description = "Set LAKEHOUSE_ROOT to this value when running on AWS."
  value       = "s3a://${aws_s3_bucket.lakehouse.bucket}"
}

output "athena_workgroup" {
  value = aws_athena_workgroup.analytics.name
}

output "emr_serverless_app_id" {
  value = aws_emrserverless_application.spark.id
}

output "emr_job_role_arn" {
  value = aws_iam_role.emr_job.arn
}

output "msk_cluster_arn" {
  value = var.enable_msk ? aws_msk_serverless_cluster.events[0].arn : null
}
