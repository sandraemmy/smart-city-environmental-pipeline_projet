terraform {
  required_providers {
    null = {
      source  = "hashicorp/null"
      version = "~> 3.2.0"
    }
  }
}

resource "null_resource" "docker_compose_infrastructure" {

  provisioner "local-exec" {
    command = "echo 'Terraform orchestre le lancement de la stack Smart City...'"
  }
}
