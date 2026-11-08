# AWS: EKS with IAM roles for service accounts, S3 Object Lock buckets, Secrets Manager, GitHub OIDC deploy role.
# terraform apply, then: terraform output -raw env_file > ../../env/aws.env
terraform {
  required_version = ">= 1.9"
  required_providers {
    aws    = { source = "hashicorp/aws", version = "~> 5.0" }
    random = { source = "hashicorp/random", version = "~> 3.6" }
  }
}

variable "admin_cidrs" {
  type        = list(string)
  description = "Networks that may reach the cluster API and the storage and secret endpoints (operators and the CI runner)."
}
variable "region" {
  type    = string
  default = "eu-west-2"
}
variable "name" {
  type    = string
  default = "govingest"
}
variable "github_repository" {
  type    = string
  default = "mmccalla/Governed_Data_Ingestion_Patterns"
}
variable "landing_retention_days" {
  type    = number
  default = 30
}
variable "evidence_retention_days" {
  type    = number
  default = 2555
}
variable "object_lock_mode" {
  type        = string
  default     = "GOVERNANCE"
  description = "COMPLIANCE: nobody, root included, can delete before the retention ends. Use it in production."
}

provider "aws" {
  region = var.region
}

data "aws_caller_identity" "me" {}
data "aws_availability_zones" "az" {}

locals {
  # Written by govingest assemble from the pipeline specifications, so the list cannot drift from the code.
  secret_refs = jsondecode(file("${path.module}/../../../build/secret-refs.json")).secret_refs
  ns          = "govingest"
  account     = data.aws_caller_identity.me.account_id
  locked      = { landing = var.landing_retention_days, evidence = var.evidence_retention_days }
}

module "vpc" {
  source             = "terraform-aws-modules/vpc/aws"
  version            = "~> 5.0"
  name               = var.name
  cidr               = "10.40.0.0/16"
  azs                = slice(data.aws_availability_zones.az.names, 0, 3)
  private_subnets    = ["10.40.0.0/19", "10.40.32.0/19", "10.40.64.0/19"]
  public_subnets     = ["10.40.96.0/22", "10.40.100.0/22", "10.40.104.0/22"]
  enable_nat_gateway = true
  single_nat_gateway = true
}

module "eks" {
  source                                   = "terraform-aws-modules/eks/aws"
  version                                  = "~> 20.0"
  cluster_name                             = var.name
  cluster_version                          = "1.33"
  vpc_id                                   = module.vpc.vpc_id
  subnet_ids                               = module.vpc.private_subnets
  enable_irsa                              = true
  cluster_endpoint_public_access           = true
  cluster_endpoint_public_access_cidrs     = var.admin_cidrs
  enable_cluster_creator_admin_permissions = true
  eks_managed_node_groups = {
    default = { instance_types = ["m6i.xlarge"], min_size = 3, max_size = 6, desired_size = 3 }
  }
  cluster_addons = { aws-ebs-csi-driver = { most_recent = true } }
  access_entries = {
    deploy = {
      principal_arn = aws_iam_role.deploy.arn
      policy_associations = {
        admin = {
          policy_arn   = "arn:aws:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy"
          access_scope = { type = "cluster" }
        }
      }
    }
  }
}

resource "aws_s3_bucket" "locked" {
  for_each            = local.locked
  bucket              = "${local.account}-${var.name}-${each.key}"
  object_lock_enabled = true
}
resource "aws_s3_bucket_object_lock_configuration" "locked" {
  for_each = local.locked
  bucket   = aws_s3_bucket.locked[each.key].id
  rule {
    default_retention {
      mode = var.object_lock_mode
      days = each.value
    }
  }
}
resource "aws_s3_bucket" "open" {
  for_each = toset(["work", "warehouse"])
  bucket   = "${local.account}-${var.name}-${each.key}"
}
resource "aws_kms_key" "storage" {
  description         = "${var.name} object storage"
  enable_key_rotation = true
}
resource "aws_s3_bucket_server_side_encryption_configuration" "locked" {
  for_each = local.locked
  bucket   = aws_s3_bucket.locked[each.key].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.storage.arn
    }
    bucket_key_enabled = true
  }
}
resource "aws_s3_bucket_server_side_encryption_configuration" "open" {
  for_each = aws_s3_bucket.open
  bucket   = each.value.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = aws_kms_key.storage.arn
    }
    bucket_key_enabled = true
  }
}
resource "aws_s3_bucket_public_access_block" "locked" {
  for_each                = local.locked
  bucket                  = aws_s3_bucket.locked[each.key].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_public_access_block" "open" {
  for_each                = aws_s3_bucket.open
  bucket                  = each.value.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

data "aws_iam_policy_document" "irsa" {
  for_each = { runner = ["govingest-runner", "govingest-receiver"], lakekeeper = ["lakekeeper"], secrets = ["govingest-secrets-reader"] }
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [module.eks.oidc_provider_arn]
    }
    condition {
      test     = "StringEquals"
      variable = "${module.eks.oidc_provider}:sub"
      values   = [for s in each.value : "system:serviceaccount:${local.ns}:${s}"]
    }
  }
}
resource "aws_iam_role" "sa" {
  for_each           = data.aws_iam_policy_document.irsa
  name               = "${var.name}-${each.key}"
  assume_role_policy = each.value.json
}

# govingest pods: put and get in landing and evidence (Object Lock stops deletes), full use of work.
resource "aws_iam_role_policy" "runner" {
  role = aws_iam_role.sa["runner"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [
    { Effect = "Allow", Action = ["s3:PutObject", "s3:GetObject", "s3:ListBucket"],
    Resource = flatten([for b in aws_s3_bucket.locked : [b.arn, "${b.arn}/*"]]) },
    { Effect = "Allow", Action = ["s3:PutObject", "s3:GetObject", "s3:DeleteObject", "s3:ListBucket"],
    Resource = [aws_s3_bucket.open["work"].arn, "${aws_s3_bucket.open["work"].arn}/*"] },
  ] })
}
# Lakekeeper reads and writes the warehouse and assumes the storage role to vend short-lived credentials.
resource "aws_iam_role" "storage" {
  name = "${var.name}-lakekeeper-storage"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect = "Allow", Action = "sts:AssumeRole", Principal = { AWS = aws_iam_role.sa["lakekeeper"].arn },
  Condition = { StringEquals = { "sts:ExternalId" = random_password.external_id.result } } }] })
}
resource "random_password" "external_id" {
  length  = 32
  special = false
}
resource "aws_iam_role_policy" "storage" {
  role = aws_iam_role.storage.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow",
    Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation"],
  Resource = [aws_s3_bucket.open["warehouse"].arn, "${aws_s3_bucket.open["warehouse"].arn}/*"] }] })
}
resource "aws_iam_role_policy" "lakekeeper_assume" {
  role   = aws_iam_role.sa["lakekeeper"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Resource = aws_iam_role.storage.arn }] })
}

resource "aws_secretsmanager_secret" "ref" {
  for_each = toset(local.secret_refs)
  name     = "govingest-${replace(each.value, "/", "-")}"
}
resource "aws_iam_role_policy" "secrets" {
  role = aws_iam_role.sa["secrets"].id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow",
  Action = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"], Resource = [for s in aws_secretsmanager_secret.ref : s.arn] }] })
}

# GitHub Actions deploys through OIDC: no access key.
resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}
resource "aws_iam_role" "deploy" {
  name = "${var.name}-github-deploy"
  assume_role_policy = jsonencode({ Version = "2012-10-17", Statement = [{
    Effect    = "Allow", Action = "sts:AssumeRoleWithWebIdentity",
    Principal = { Federated = aws_iam_openid_connect_provider.github.arn },
    Condition = { StringEquals = { "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com",
  "token.actions.githubusercontent.com:sub" = "repo:${var.github_repository}:environment:aws" } } }] })
}
resource "aws_iam_role_policy" "deploy" {
  role   = aws_iam_role.deploy.id
  policy = jsonencode({ Version = "2012-10-17", Statement = [{ Effect = "Allow", Action = ["eks:DescribeCluster"], Resource = module.eks.cluster_arn }] })
}

output "env_file" {
  sensitive = true
  value = join("\n", [
    "CLOUD_REGION=${var.region}",
    "CLUSTER_NAME=${module.eks.cluster_name}",
    "LANDING_BUCKET=${aws_s3_bucket.locked["landing"].bucket}",
    "EVIDENCE_BUCKET=${aws_s3_bucket.locked["evidence"].bucket}",
    "WORK_BUCKET=${aws_s3_bucket.open["work"].bucket}",
    "WAREHOUSE_BUCKET=${aws_s3_bucket.open["warehouse"].bucket}",
    "GOVINGEST_IDENTITY=${aws_iam_role.sa["runner"].arn}",
    "LAKEKEEPER_IDENTITY=${aws_iam_role.sa["lakekeeper"].arn}",
    "LAKEKEEPER_STORAGE_ROLE_ARN=${aws_iam_role.storage.arn}",
    "LAKEKEEPER_EXTERNAL_ID=${random_password.external_id.result}",
    "SECRETS_READER_IDENTITY=${aws_iam_role.sa["secrets"].arn}",
  ])
}
output "github_variables" {
  value = { AWS_DEPLOY_ROLE_ARN = aws_iam_role.deploy.arn, AWS_CLUSTER = module.eks.cluster_name, AWS_REGION = var.region }
}
