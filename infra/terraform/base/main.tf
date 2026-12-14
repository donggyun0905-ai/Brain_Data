# E1 실험 바탕 (오래 두는 것): 결과 S3 버킷 + 월 예산 경보.  ADR-0006, 설계 원칙 10
#   terraform -chdir=infra/terraform/base init && terraform -chdir=infra/terraform/base apply
# 실험 장비(e1/)를 지워도 결과는 여기 남는다. 이 묶음은 돈이 거의 안 든다 (S3 저장량만).
terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.80" }
  }
}

provider "aws" {
  region = var.region
  default_tags { tags = { project = "brain-data", stack = "base" } }
}

data "aws_caller_identity" "me" {}

# ── 결과 버킷: 공개 차단, 암호화, 오래된 버전 정리 ─────────────────────
resource "aws_s3_bucket" "results" {
  bucket = "brain-data-e1-${data.aws_caller_identity.me.account_id}" # 버킷 이름은 전 세계에서 하나라 계정 번호를 붙인다
}

resource "aws_s3_bucket_public_access_block" "results" {
  bucket                  = aws_s3_bucket.results.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "results" {
  bucket = aws_s3_bucket.results.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}

resource "aws_s3_bucket_versioning" "results" {
  bucket = aws_s3_bucket.results.id
  versioning_configuration { status = "Enabled" } # 실수로 덮어써도 되돌릴 수 있게
}

resource "aws_s3_bucket_lifecycle_configuration" "results" {
  bucket = aws_s3_bucket.results.id
  rule {
    id     = "old-versions"
    status = "Enabled"
    filter {}
    noncurrent_version_expiration { noncurrent_days = 30 }
    abort_incomplete_multipart_upload { days_after_initiation = 3 }
  }
}

# ── 월 예산 경보 (기획서 비용 안전장치) ───────────────────────────────
# 실제 사용 50%·80%·100%, 예측 100%에서 메일. 경보일 뿐 자원을 끄지는 않는다 → e1/의 자동 종료가 2차 안전장치
resource "aws_budgets_budget" "monthly" {
  name         = "brain-data-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.monthly_budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  dynamic "notification" {
    for_each = [50, 80, 100]
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      notification_type          = "ACTUAL"
      subscriber_email_addresses = [var.alert_email]
    }
  }
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.alert_email]
  }
}
