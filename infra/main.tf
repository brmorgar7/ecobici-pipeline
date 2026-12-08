# Fase 4.3: el bucket S3 que será el lake de Ecobici (bronze, silver, ...).

# Pregunta a AWS "¿quién soy?" (lo mismo que `aws sts get-caller-identity`).
# Usamos el número de cuenta para que el nombre del bucket sea único en el mundo.
data "aws_caller_identity" "current" {}

locals {
  lake_bucket_name = "ecobici-lake-${data.aws_caller_identity.current.account_id}"
}

# ---------- El bucket ----------
resource "aws_s3_bucket" "lake" {
  bucket = local.lake_bucket_name

  # false: `terraform destroy` falla si el bucket tiene archivos.
  # Es un seguro contra borrar el lake por accidente.
  force_destroy = false
}

# ---------- Nada público, nunca ----------
resource "aws_s3_bucket_public_access_block" "lake" {
  bucket = aws_s3_bucket.lake.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# ---------- Versionado: red de seguridad ----------
# Si Spark sobreescribe o borra un archivo, la versión anterior se guarda
# unos días: puedes recuperarla en vez de volver a correr todo el pipeline.
resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id

  versioning_configuration {
    status = "Enabled"
  }
}

# ---------- Limpieza automática ----------
# Sin esto, las versiones viejas se acumularían para siempre (y se cobran).
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "limpieza"
    status = "Enabled"

    filter {} # aplica a todo el bucket

    # Versiones viejas: se borran N días después de ser reemplazadas
    noncurrent_version_expiration {
      noncurrent_days = var.noncurrent_version_days
    }

    # Subidas grandes que se cortaron a medias: basura invisible que también cobra
    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  # La regla de versiones viejas necesita que el versionado ya exista
  depends_on = [aws_s3_bucket_versioning.lake]
}