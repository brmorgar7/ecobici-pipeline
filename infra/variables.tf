# Parámetros de la infraestructura. Los default sirven para tu Mac;
# en CI (fase 4.5/4.6) los vamos a sobreescribir.

variable "region" {
  description = "Región del proyecto de AWS (en modo simple está fija en us-east-2)"
  type        = string
  default     = "us-east-2"
}

variable "aws_profile" {
  description = "Perfil de ~/.aws/config creado con `aws login --profile ecobici`"
  type        = string
  default     = "ecobici"
}

variable "noncurrent_version_days" {
  description = "Días que se guardan las versiones viejas de cada archivo del lake"
  type        = number
  default     = 7
}