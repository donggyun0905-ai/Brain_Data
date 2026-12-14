variable "region" {
  type    = string
  default = "ap-northeast-2"
}

variable "instance_type" {
  type        = string
  description = "기획서의 32GB급. m6i.2xlarge = 8 vCPU / 32GiB (스팟 시간당 가격은 그때그때 다름 — 추측으로 쓰지 말고 콘솔에서 확인)"
  default     = "m6i.2xlarge"
}

variable "spot_max_price_usd" {
  type        = string
  description = "스팟 최고 시간당 가격(달러). 비우면 온디맨드 가격까지 허용"
  default     = ""
}

variable "disk_gb" {
  type        = number
  description = "Parquet(11월 30일치) + Kafka 7일 + 이미지"
  default     = 100
}

variable "max_hours" {
  type        = number
  description = "켠 뒤 이 시간이 지나면 스스로 꺼지고 지워진다 (실험이 더 길면 늘려서 다시 apply)"
  default     = 8
}

variable "results_bucket" {
  type        = string
  description = "base/의 출력 results_bucket"
}

variable "data_prefix" {
  type        = string
  description = "결과 버킷 안 Parquet 위치. PC에서 미리 올려 둔다: aws s3 sync data/parquet/2019-11 s3://<버킷>/parquet/2019-11"
  default     = "parquet/2019-11"
}

variable "repo_url" {
  type    = string
  default = "https://github.com/donggyun0905-ai/brain_data.git"
}

variable "repo_ref" {
  type        = string
  description = "실험할 브랜치·태그·커밋 (결과에 함께 남긴다)"
  default     = "main"
}
