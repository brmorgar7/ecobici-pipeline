# Valores que Terraform imprime al final y que puedes leer con `terraform output`.

output "lake_bucket_name" {
  description = "Nombre del bucket del lake"
  value       = aws_s3_bucket.lake.bucket
}

output "lake_bucket_arn" {
  description = "ARN del bucket (lo usaremos en las políticas de IAM de la 4.5)"
  value       = aws_s3_bucket.lake.arn
}

output "lake_uri" {
  description = "Ruta base del lake para Spark (s3a://) y DuckDB (s3://)"
  value       = "s3://${aws_s3_bucket.lake.bucket}"
}