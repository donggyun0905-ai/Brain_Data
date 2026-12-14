# E1 실험 장비 (쓸 때만 만들고 끝나면 지운다): 스팟 인스턴스 1대.  ADR-0006, 설계 원칙 10
#   terraform -chdir=infra/terraform/e1 init
#   terraform -chdir=infra/terraform/e1 apply     ← 돈이 나가기 시작한다
#   terraform -chdir=infra/terraform/e1 destroy   ← 실험이 끝나면 반드시
#
# 안전장치
#   - 들어오는 포트가 하나도 없다. 접속은 SSM Session Manager로만 (SSH 키·22번 포트 없음)
#   - NAT Gateway·관리형 서비스 없음. 기본 VPC의 공인 서브넷 + 공인 IP(나가는 연결용)
#   - max_hours가 지나면 스스로 꺼진다. 스팟 1회 요청이라 꺼지면 인스턴스가 지워진다(terminate)
#   - 인스턴스 권한: SSM 접속 + 결과 버킷 읽기·쓰기뿐
terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 5.80" }
  }
}

provider "aws" {
  region = var.region
  default_tags { tags = { project = "brain-data", stack = "e1" } }
}

# ── 네트워크: 기본 VPC (새로 만들지 않는다) ─────────────────────────
data "aws_vpc" "default" { default = true }

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

resource "aws_security_group" "e1" {
  name_prefix = "brain-data-e1-"
  description = "E1: no inbound (SSM only), all outbound"
  vpc_id      = data.aws_vpc.default.id

  egress {
    description = "packages, images, S3, SSM" # 패키지·이미지·S3·SSM (AWS는 영문만 받음)
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
  lifecycle { create_before_destroy = true }
}

# ── 권한: SSM 접속 + 결과 버킷만 ─────────────────────────────────────
data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "e1" {
  name_prefix        = "brain-data-e1-"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.e1.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

data "aws_iam_policy_document" "results" {
  statement {
    actions   = ["s3:ListBucket"]
    resources = ["arn:aws:s3:::${var.results_bucket}"]
  }
  statement {
    actions   = ["s3:GetObject", "s3:PutObject"]
    resources = ["arn:aws:s3:::${var.results_bucket}/*"]
  }
}

resource "aws_iam_role_policy" "results" {
  name_prefix = "results-"
  role        = aws_iam_role.e1.id
  policy      = data.aws_iam_policy_document.results.json
}

resource "aws_iam_instance_profile" "e1" {
  name_prefix = "brain-data-e1-"
  role        = aws_iam_role.e1.name
}

# ── 인스턴스 ─────────────────────────────────────────────────────────
# Ubuntu 24.04 공식 이미지 (SSM 에이전트가 들어 있음). 이미지 번호는 AWS가 알려 주는 최신값
data "aws_ssm_parameter" "ubuntu" {
  name = "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
}

resource "aws_instance" "e1" {
  ami                    = data.aws_ssm_parameter.ubuntu.value
  instance_type          = var.instance_type
  subnet_id              = data.aws_subnets.default.ids[0]
  vpc_security_group_ids = [aws_security_group.e1.id]
  iam_instance_profile   = aws_iam_instance_profile.e1.name

  associate_public_ip_address          = true        # 나가는 연결용 (NAT Gateway 대신). 들어오는 포트는 없음
  instance_initiated_shutdown_behavior = "terminate" # 스스로 끄면 지워진다 → 깜빡 켜 둔 비용 방지

  instance_market_options {
    market_type = "spot"
    spot_options {
      spot_instance_type             = "one-time"
      instance_interruption_behavior = "terminate"
      max_price                      = var.spot_max_price_usd == "" ? null : var.spot_max_price_usd
    }
  }

  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.disk_gb
    delete_on_termination = true
    encrypted             = true
  }

  metadata_options {
    http_tokens = "required" # IMDSv2만
  }

  user_data = templatefile("${path.module}/user_data.sh.tftpl", {
    max_hours      = var.max_hours
    repo_url       = var.repo_url
    repo_ref       = var.repo_ref
    results_bucket = var.results_bucket
    data_prefix    = var.data_prefix
  })
  user_data_replace_on_change = true

  tags = { Name = "brain-data-e1" }
}
