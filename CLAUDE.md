# Data Brain — Claude 작업 안내

새 세션을 시작하면 이 파일을 먼저 읽는다. 결정의 근거는 `docs/adr/`, 전체 계획은 최종 기획서에 있다.

- 최종 기획서: https://claude.ai/code/artifact/e8034996-53e3-4d2d-ba6e-f7d6e84507d6
- 목표: 대기업 데이터 엔지니어 취업용 포트폴리오. 2026-10-19 ~ 2027-03-28, 1인 진행
- 사용자는 실무 도구를 익히는 단계. 설명은 한국어로, 처음 보는 사람도 이해할 수 있게 한다

## Dativus 연결 (2026-12-12, ADR-0007)
쇼핑 로그는 구조를 시험·학습시키기 위한 데이터다. 실제 입력은 Dativus(멀티 에이전트 챗봇)의 대화이며,
이 레포는 AI의 "주의와 기억 정리"를 맡는다. 레포는 따로 두고 `dativus.episodes` 토픽으로 연결한다.

## 한 줄 요약
트래픽이 폭증하면 덜 중요한 데이터를 스스로 골라 덜 보고(예측형 제어기 + 혼합 샘플링),
매일 밤 그날 폭증 구간을 원래 속도로 재생해 처리 능력 모델을 고치는(수면 재생) 실시간 파이프라인.

## 반드시 지킬 설계 원칙 (근거: 사전 검증 시뮬레이션, sim/)
1. 구매는 별도 토픽 + 별도 Flink 작업(`vital_job.py`). 절대 거르지 않는다
2. 거르는 판단은 메시지 머리말만 읽는다 (`wire.peek`). 본문 JSON은 통과한 것만 파싱
3. Kafka에 쌓인 데이터를 **읽을 때** 현재 비율로 거른다
4. 제어기는 Kafka에서 1초마다 밀림을 직접 읽는다. Prometheus(15초 주기)를 제어에 쓰지 않는다
5. 혼합 샘플링: 상위 사용자는 이벤트 단위, 나머지는 겹치는 사용자 해시. 남긴 이벤트에 비율을 실어 1/비율로 집계
6. Kafka 키는 user_id. 상품·카테고리 집계는 소금(salt) 2단계 집계
7. 걸러진 데이터도 버리지 않는다 (Kafka 7일 + Parquet/Iceberg 보관 → 밤에 재계산)
8. 수면 재생은 Parquet 보관본을 재생기로 원래 간격대로 `replay.` 토픽에 다시 보낸다
9. ClickHouse는 ReplacingMergeTree, 워터마크에는 유휴 시간(with_idleness)
10. 관리형 클라우드 서비스(MSK, EMR, Managed Flink)와 NAT Gateway는 쓰지 않는다 (예산 약 20만 원)

## 코드로 확인한 사실 (2026-10-16)
- PyFlink 2.2.1은 Python 3.11/3.12용 설치 파일만 있다 → **Python 3.12 고정**
- PyFlink 2.2.1 KafkaSource는 `set_value_only_deserializer`만 있다 → 키·헤더를 못 읽음 → 머리말 형식 (ADR-0005)
- PyFlink에 `BroadcastProcessFunction`, `KafkaOffsetsInitializer.timestamp()`, `set_bounded()`, `WatermarkStrategy.with_idleness` 있음
- 시뮬레이션: 조절 없음 신선도 p99 810초 / 단계형 1.9초 / 예측형 0.1초. 버린 양은 셋 다 약 58% (처리 능력이 결정)
- 샘플링: 이벤트 무작위는 퍼널을 최대 +16%p 왜곡, 사용자 해시는 총량 오차 최대 18%, 혼합 방식이 둘 다 해결

## 폴더
```
src/databrain/
  wire.py                 메시지 머리말 형식
  sampling/hashing.py     혼합 샘플링 판단, 가중치
  sampling/heavy.py       상위 사용자 판별 (Count-Min Sketch)
  controller/rate_model.py 예측형 비율 계산 (순수 함수, 테스트 있음)
  controller/lag.py       Kafka 밀림·유입 속도 계산
  controller/main.py      1초 제어 루프 (--memory-capacity를 주면 대화 기억 레인도)
  controller/memory_rate.py 대화 기억 레인 casual 비율 계산 (순수 함수, 테스트 있음)
  replayer/prepare.py     REES46 CSV → 시간순 Parquet (DuckDB)
  replayer/schedule.py    배속·폭증 시간표
  replayer/faults.py      중복·지연 주입 + 정답 기록
  replayer/main.py        Kafka로 재생
  flink_jobs/main_job.py  장바구니·조회 경로 (뼈대, 11월 실행 검증)
  flink_jobs/vital_job.py 구매 경로 (뼈대)
  flink_jobs/memory_job.py Dativus 대화 기억 경로 (뼈대, ADR-0007)
  memory/salience.py      기억할 가치 판단 core/casual (순수 함수, 테스트 있음)
  memory/route.py         대화 턴 → 기억 레코드 (core 항상, casual 혼합 샘플링)
  memory/sleep.py         수면 재생: 장기 기억으로 옮길 턴 고르기 (순수 함수, 테스트 있음)
  memory/sleep_main.py    밤 배치: ClickHouse → Dativus 통합 API → status='consolidated'
                          (밤 순서는 make memory-night: memory_job rescue → sleep_main)
sim/                      사전 검증 시뮬레이션 3종
infra/                    Docker, Kafka 토픽, ClickHouse, Prometheus
docs/adr/                 기술 결정 기록
docs/week1.md             첫 주 체크리스트
```

## 명령
- 테스트: `make test` (브로커 없이 실행. 새 순수 로직에는 테스트를 같이 추가)
- 시뮬레이션 재현: `make sim`
- 기본 구성 실행: `make up-core` / 종료: `make down`

## 현재 단계와 다음 할 일
- 단계: 1단계 (환경·재생기·데이터 준비, ~11/8)
- 다음: `docs/week1.md` 체크리스트 진행. 특히 이미지 태그와 Flink Dockerfile 빌드 확인
- 검문소: 12/6 E1 기준선 → 1/31 H1·H2 검증 → 2/28 기능 동결 → 3/28 완성

## 작업 규칙
- 코드 주석과 문서는 한국어
- 추측한 값은 추측이라고 적는다 (예: 이미지 태그, 메모리 추정치)
- 결정을 바꾸면 `docs/adr/`에 새 기록을 추가하고 기획서도 갱신 요청
- 실험 결과 수치는 3회 반복 중앙값과 범위로 기록
