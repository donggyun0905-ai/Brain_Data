variable "region" {
  type    = string
  default = "ap-northeast-2" # 서울
}

variable "monthly_budget_usd" {
  type        = number
  description = "월 예산(달러). 전체 예산 약 20만 원을 실험 달 수로 나눈 값 (추측: 3개월이면 약 50달러)"
  default     = 50
}

variable "alert_email" {
  type        = string
  description = "예산 경보를 받을 메일. terraform.tfvars에만 적는다 (공개 저장소에 올리지 않음)"
}
