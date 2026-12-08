# Versiones de Terraform y de los providers.
# Igual que pyproject.toml: aquí van los RANGOS; las versiones exactas
# (y sus hashes) quedan en .terraform.lock.hcl, que SÍ se commitea.

terraform {
  required_version = ">= 1.17"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75" # acepta 6.75, 6.76, ... pero no 7.0
    }
  }
}