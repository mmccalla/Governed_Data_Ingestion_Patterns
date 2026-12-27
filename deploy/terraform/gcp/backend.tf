# Remote state with a lock. The bucket must exist before the first init. deploy/README.md has the commands.
#   terraform init -backend-config="bucket=<project>-tfstate"
terraform {
  backend "gcs" {
    prefix = "govingest"
  }
}
