terraform {
  required_version = ">= 1.12"

  # State lives beside the manifest, as on AWS and Azure: the installer addresses it with
  # `-backend-config=path=...` at init, so one generation directory holds one installation.
  backend "local" {}

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 8.10"
    }
  }
}

# Authentication is Application Default Credentials: the operator's `gcloud auth application-default
# login`, never a key file. The installer runs as a signed-in user; the deployed App has no part in
# the apply.
#
# Every request names the installation's project as its quota project. Without it, user credentials
# bill their quota to the gcloud client's own project, which refuses Service Networking and Secret
# Manager calls ("API has not been used in project ..."). The operator therefore needs
# serviceusage.services.use on the project, which Owner, Editor and Service Usage Consumer carry.
provider "google" {
  project               = var.project
  region                = var.region
  zone                  = var.zone
  user_project_override = true
  billing_project       = var.project
}
