# Environment files

One file for each cloud: `gcp.env`, `aws.env` or `azure.env`. `terraform output -raw env_file > deploy/env/<cloud>.env`
writes it from the Terraform outputs. The files hold names and identifiers, not secrets. The scripts replace only
these names in the manifests.

Make sure that the file ends with a newline before you add the source endpoints. Write each source endpoint
on its own line. A heredoc append joins the first line to the last line if that line has no newline.
