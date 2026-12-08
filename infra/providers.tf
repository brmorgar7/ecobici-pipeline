# Con qué cuenta y región habla Terraform.

provider "aws" {
  region  = var.region
  profile = var.aws_profile # credenciales temporales de `aws login` (sin access keys)

  # Etiquetas que se ponen solas en TODOS los recursos que cree este provider:
  # así en la consola (y en la factura) sabes qué es de Ecobici y quién lo creó.
  default_tags {
    tags = {
      Project   = "ecobici"
      ManagedBy = "terraform"
      Repo      = "brmorgar7/ecobici-pipeline"
    }
  }
}