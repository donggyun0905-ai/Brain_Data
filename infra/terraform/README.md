# AWS (E1 실험 장비) — Terraform

ADR-0006: 관리형 서비스·NAT Gateway 없이 EC2 한 대로. 예산 전체 약 20만 원.
**apply = 돈이 나간다.** 실험이 끝나면 `e1`은 반드시 `destroy`.

| 폴더 | 무엇 | 언제 |
|---|---|---|
| `base/` | 결과 버킷(S3, 공개 차단·암호화·버전) + 월 예산 경보(메일) | 처음 한 번 만들어 두고 둔다 (거의 0원) |
| `e1/` | 스팟 인스턴스 1대 (기본 m6i.2xlarge, 8 vCPU/32GiB) | 실험할 때만 만들고 끝나면 지운다 |

## 안전장치 (e1)
- 들어오는 포트 0개. 접속은 SSM Session Manager (`aws ssm start-session`). SSH 키·22번 없음
- `max_hours`(기본 8시간)가 지나면 스스로 꺼지고, 끄면 인스턴스가 지워진다 (`terminate`)
- 스팟 1회 요청: 회수돼도 다시 뜨지 않는다 (몰래 계속 과금되지 않음)
- 인스턴스 권한은 SSM 접속 + 결과 버킷 읽기·쓰기뿐. 디스크 암호화, IMDSv2만
- 상태 파일(`*.tfstate`)·`terraform.tfvars`는 커밋하지 않는다 (.gitignore)

## 순서
```bash
# 0) PC에 AWS CLI 로그인(aws configure 또는 SSO)과 Terraform이 있어야 한다
# 1) 바탕 (한 번)
cd infra/terraform/base
cp terraform.tfvars.example terraform.tfvars   # alert_email 등 채우기
terraform init && terraform plan               # plan으로 무엇이 생기는지 먼저 본다
terraform apply
terraform output results_bucket

# 2) 데이터 올리기 (PC에서 한 번, Kaggle 원본을 EC2에서 다시 받지 않게)
aws s3 sync data/parquet/2019-11 s3://<results_bucket>/parquet/2019-11

# 3) 실험 장비
cd ../e1
cp terraform.tfvars.example terraform.tfvars   # results_bucket, repo_ref
terraform init && terraform plan
terraform apply
$(terraform output -raw connect)               # 접속 → sudo -iu ubuntu
cat ~/E1_READY ~/E1_COMMIT                      # 준비 끝났는지, 어느 커밋인지

# 4) 결과를 버킷으로 → 반드시 지우기
aws s3 sync ~/data-brain/data/runs s3://<results_bucket>/runs/$(date +%F)
terraform destroy
```

## 아직 모르는 것 (추측 표시)
- m6i.2xlarge 스팟 시간당 가격: 콘솔에서 확인 후 기록. `spot_max_price_usd`로 상한을 둘 수 있다
- 디스크 100GB: Parquet(11월치) + Kafka 7일 + 이미지로 잡은 추측. E1 첫 실행에서 `df -h`로 확인
- 월 예산 50달러: 20만 원을 3개월로 나눈 추측
