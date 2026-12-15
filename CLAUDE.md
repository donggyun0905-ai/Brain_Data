# Data Brain — Claude 작업 안내

새 세션을 시작하면 이 파일을 먼저 읽고, 이어서 `docs/devlog.md`(현재 상황·다음 할 일·다른 PC 시작 방법)를 읽는다.
결정의 근거는 `docs/adr/`, 전체 계획은 최종 기획서에 있다.

- 최종 기획서: https://claude.ai/code/artifact/e8034996-53e3-4d2d-ba6e-f7d6e84507d6
- 목표: 대기업 데이터 엔지니어 취업용 포트폴리오. 2026-10-19 ~ 2027-03-28, 1인 진행
- 사용자는 실무 도구를 익히는 단계. 설명은 한국어로, 처음 보는 사람도 이해할 수 있게 한다

## Dativus 연결 (2026-12-12, ADR-0024)
쇼핑 로그는 구조를 시험·학습시키기 위한 데이터다. 실제 입력은 Dativus(멀티 에이전트 챗봇)의 대화이며,
이 레포는 AI의 "주의와 기억 정리"를 맡는다. 레포는 따로 두고 `dativus.episodes` 토픽으로 연결한다.
PC 연결 시험(2026-12-12)에서 대화 → Kafka → Flink → ClickHouse → 밤 정리 → Dativus Neo4j 한 바퀴를 확인했다.

Dati(Dativus 데스크톱 캐릭터)가 본 창·탭 구간은 `dativus.activity` → ClickHouse Kafka 엔진 → `activity_segments`
(Flink 없음, 거르지 않음, ADR-0025).

## 한 줄 요약
트래픽이 폭증하면 덜 중요한 데이터를 스스로 골라 덜 보고(예측형 제어기 + 혼합 샘플링),
매일 밤 그날 폭증 구간을 원래 속도로 재생해 처리 능력 모델을 고치는(수면 재생) 실시간 파이프라인.

## 반드시 지킬 설계 원칙 (근거: 사전 검증 시뮬레이션, sim/)
1. 구매는 별도 토픽 + 별도 Flink 작업(`vital_job.py`). 절대 거르지 않는다
2. 거르는 판단은 메시지 머리말만 읽는다 (`wire.peek`). 본문 JSON은 통과한 것만 파싱
   머리말: `user_id ⇥ event_id ⇥ event_ms ⇥ ingest_ms ⇥ JSON` (ADR-0005, 0007)
3. Kafka에 쌓인 데이터를 **읽을 때** 현재 비율로 거른다
4. 제어기는 1초마다 밀림을 직접 읽는다: 끝 위치는 Kafka, 처리 위치는 Flink REST + 추측 항법, 커밋 위치는 대비책 (ADR-0008).
   Prometheus(15초 주기)를 제어에 쓰지 않는다
5. 혼합 샘플링: 상위 사용자는 이벤트 단위, 나머지는 겹치는 사용자 해시. 남긴 이벤트에 비율을 실어 1/비율로 집계.
   상위 = 사용자별 30분 감쇠 건수 50 이상(봇 안전장치), 이벤트 시각 기준 정확 집계 (ADR-0010, 0011)
6. Kafka 키는 user_id. 상품·카테고리 집계는 소금(salt) 2단계 집계
7. 걸러진 데이터도 버리지 않는다 (Kafka 7일 + Parquet/Iceberg 보관 → 밤에 재계산)
8. 수면 재생은 Parquet 보관본을 재생기로 원래 간격대로 `replay.` 토픽에 다시 보낸다
9. ClickHouse는 ReplacingMergeTree, 워터마크에는 유휴 시간. 워터마크는 SQL Kafka 소스에서 파티션별로 (ADR-0007)
10. 관리형 클라우드 서비스(MSK, EMR, Managed Flink)와 NAT Gateway는 쓰지 않는다 (예산 약 20만 원)

## 코드로 확인한 사실 (2026-10-16)
- PyFlink 2.2.1은 Python 3.11/3.12용 설치 파일만 있다 → **Python 3.12 고정**
- PyFlink 2.2.1 KafkaSource는 `set_value_only_deserializer`만 있다 → 키·헤더를 못 읽음 → 머리말 형식 (ADR-0005)
- PyFlink에 `BroadcastProcessFunction`, `KafkaOffsetsInitializer.timestamp()`, `set_bounded()`, `WatermarkStrategy.with_idleness` 있음
- 시뮬레이션: 조절 없음 신선도 p99 810초 / 단계형 1.9초 / 예측형 0.1초. 버린 양은 셋 다 약 58% (처리 능력이 결정)
- 샘플링: 이벤트 무작위는 퍼널을 최대 +16%p 왜곡, 사용자 해시는 총량 오차 최대 18%, 혼합 방식이 둘 다 해결

## 개발 PC에서 확인한 사실 (2026-10-17, 자세한 내용은 docs/week1.md)
- Windows 11, PC 메모리 15.4GB, Docker(WSL2) 할당 8GB → core 전체(한도 합 약 11GB)는 그대로 못 띄움
- make 없음 → PyCharm 실행 구성(.idea/runConfigurations) 사용. PC에서 Kafka 주소는 `localhost:29092`
- 이미지 태그 전부 존재 확인. Flink 커넥터는 `5.0.0-2.2`, Flink 이미지 안 Python 3.12.3
- 재생기 단일 프로세스 최대 약 39,000건/초 (3회 중앙값, 범위 36,000~48,000)
- PC에서는 `docker compose -f docker-compose.yml -f docker-compose.local.yml --profile core up -d kafka kafka-init jobmanager taskmanager` (ADR-0006)
- **PyFlink `from_source`는 Python TimestampAssigner를 오류 없이 무시한다** → 워터마크는 `flink_jobs/watermarks.py`의 SQL 소스로 (ADR-0007)
- vital_job·main_job 가짜 데이터로 실행·정답 대조 통과 (따라잡기 포함, 조회 30% 거르기 추정 오차 -0.9%)

## 실제 데이터 (2026-10-18, REES46 2019-Nov, 자세한 내용은 docs/week1.md)
- 10월 대신 **11월** 사용: 67,501,979행, 30일. 11/15~17은 하루 620만~650만 건으로 평소의 약 3.7배 (실제 폭증)
- 이벤트 비율 조회 94.15% / 장바구니 4.49% / 구매 1.36%. 완전 중복 0.149%. 상위 1% 사용자가 조회의 17.5%
- 실제 시간 평균 26건/초 → 100배속 약 2,600건/초. PC에서는 10~30배속으로 재생
- `prepare`는 2단계(split → sort). 한 번에 정렬하면 PC 메모리 부족
- 실제 데이터로 Flink 정답 대조 6회(실시간 3, 따라잡기 3) 모두 일치, 제어기 비교 3회씩 (ADR-0007, 0008)
- 1분 안에 몰아 보는 사용자는 거의 없다 (사용자·분당 조회 최대 13). 상위 사용자 처리 이득은 작고, 기준이 낮으면 세션 경로가 끊긴다 (ADR-0010, 0011)
- 가짜 봇(시간당 1,800건) 20개를 넣으면 사용자 해시만으로는 범주·분 오차 54% → 71%, 50건 기준이 53%로 되돌림. Flink 거르기도 정답과 일치 (ADR-0011, `tools/verify_shedding.py`)
- Flink 출력은 Kafka 기록 시각이 이벤트 시각(2019년) → 집계 토픽은 `message.timestamp.type=LogAppendTime`

## H2 가설과 오차 범위 (2026-10-19, ADR-0015)
- 기획서 H2 기준: ① 95% 오차 범위가 실제값을 95% 안팎 포함 ② 퍼널 편향 1%p 이내 ③ 통과 10%에서 5분 조회수 오차 **8%** 이내 (2026-12-15 갱신, 원래 3%)
- **기준 ③은 달성 불가**: 실측 7.2% (목표 3%의 2.4배). 3%는 통과 약 50%에서나 지켜짐 → **기획서를 8%로 갱신함 (2026-12-15, 홈랩 실제 스택 실측도 7.2%)**
- 분산은 묶음 추출로 센다. 단순 이항 분산은 적중률 80% 미만 → 반드시 `sampling/interval.py`를 쓴다
- 적중률 실측: 1분 창 91.9~94.7%, 5분 창 86.0~93.1%. **식은 맞고 남긴 표본만으로 하는 추정이 원인**
  (정답 분산을 쓰면 어디서나 94.3~95.5%). 묶음 크기가 들쭉날쭉하면 `V^`가 작게 나온다
- → 화면 기본 단위는 1분. 5분 이상은 수면 재생 확정값의 `Σ A²`로 보정한다 (ADR-0014 1단계와 연결)
- 통과 10% / 1분 칸의 평균 상대 반폭은 49% (화면에 '±50%'가 달린다). 창 총량은 ±9.7%

## 처리 능력 측정 (2026-10-20, ADR-0017·0019·0022·0023)
- 수면 재생 2단계는 **창 방식**(`sleep/fit.py`의 `fit_from_rates`)을 쓴다. 1초 단위 뺄셈은
  실제 기록에서 35~39%가 음수가 되어 못 쓴다 (ADR-0017)
- **아직 하드웨어 처리 능력을 잰 적이 없다** (ADR-0023). 보고된 641~735는 '제어기가 허용한
  읽기 속도'였다. 서 있던 밀림이 대부분 소스가 앞서 읽은 양(`moving`, 중앙 310~391건)이어서
  꽉 찬 것으로 착각했다. 포화 판정을 고치면 그 기록에서 창이 0개가 된다
- **맞는 검사는 '준 capacity를 바꿔도 되찾은 값이 같은가'다.** r²가 0.998이고 창 길이에 둔감해도
  값이 맞다는 뜻이 아니다 (1200 → 634.8, 640 → 343.6으로 1.8배 달라졌다)
- 실측으로 확인된 것: **과대추정이 신선도를 깬다.** capacity 1200에서 p99 5.81초(목표 5초 초과),
  640에서 4.09초. 모를 때는 낮게 주는 쪽이 안전하다 (ADR-0002와 일치)
- 처리 능력을 재려면 **벽시계로 길게, 비율이 여러 값에서** 꽉 차야 한다 (ADR-0023의 '다음 실험 설계')

## 제어기 밀림 신호 (2026-10-18, ADR-0008)
- Flink 커밋 위치는 실측 7~9초 늦다. 체크포인트를 1초로 줄여도 같다 → 처리 위치는 Flink REST currentOffset(+1)
- Flink REST 지표는 기본 10초마다 갱신 → `metrics.fetcher.update-interval: 1s`
- `FLINK_PROPERTIES` 블록 안에 `#` 주석 금지 (Flink가 값으로 읽어 시작 실패)
- 제어기 버전은 시작 시각(ms)부터 센다 (0부터 세면 재시작 후 Flink가 새 비율을 무시)
- 실제 확인: 밀림 착각 8초 → 0초, 비율 회복 17초 → 5초. 비교 실험은 `--signal commit`, 도구는 `tools/`

## 폴더
```
src/databrain/
  wire.py                 메시지 머리말 형식
  sampling/hashing.py     혼합 샘플링 판단, 가중치
  sampling/heavy.py       상위 사용자 판별 (사용자별 시간 감쇠 건수)
  sampling/interval.py    오차 범위 (묶음 추출 분산, 더해지는 형태. ADR-0015)
  controller/rate_model.py 예측형 비율 계산 (순수 함수, 테스트 있음)
  controller/lag.py       밀림·유입 속도 계산, Flink REST 처리 위치, 추측 항법
  controller/main.py      1초 제어 루프 (--memory-capacity를 주면 대화 기억 레인도)
  controller/memory_rate.py 대화 기억 레인 casual 비율 계산 (순수 함수, 테스트 있음. ADR-0024)
  replayer/prepare.py     REES46 CSV → 시간순 Parquet (DuckDB)
  replayer/schedule.py    배속·폭증 시간표
  replayer/faults.py      중복·지연 주입 + 정답 기록
  replayer/main.py        Kafka로 재생
  sleep/fit.py            그날 기록에서 처리 능력·거르기 비용 되찾기 (순수 함수, 테스트 있음. ADR-0014)
  flink_jobs/main_job.py  장바구니·조회 경로 (뼈대, 11월 실행 검증)
  flink_jobs/vital_job.py 구매 경로 (뼈대)
  flink_jobs/memory_job.py Dativus 대화 기억 경로 (live / rescue, ADR-0024)
  memory/salience.py      기억할 가치 판단 core/casual (순수 함수, 테스트 있음)
  memory/route.py         대화 턴 → 기억 레코드 (core 항상, casual 혼합 샘플링)
  memory/sleep.py         대화 기억 수면 재생: 장기 기억으로 옮길 턴 고르기 (순수 함수, 테스트 있음)
  memory/sleep_main.py    밤 배치: ClickHouse → Dativus 통합 API → status='consolidated'
                          (밤 순서는 make memory-night: memory_job rescue → sleep_main)
  activity/summary.py     Dati 창·탭 구간 하루 정리 (순수 함수, 테스트 있음. ADR-0025)
  activity/summary_main.py ClickHouse activity_segments → 하루 정리 출력 (make activity-day)
  activity/night.py       밤: 어제·오늘 하루 요약 → Dativus 장기 기억 (make activity-night, memory-night 마지막 단계)
sim/                      사전 검증 시뮬레이션 (제어기 신호 비교 compare_lag_signals.py 포함)
tools/                    실제 스택 측정 도구 (밀림 신호, 제어기 비교, 상위 사용자 기준, ClickHouse 대조, H2 실측)
infra/                    Docker, Kafka 토픽, ClickHouse, Prometheus
docs/adr/                 기술 결정 기록
docs/devlog.md            지금 상황, 다음 할 일, 다른 PC에서 시작하기
docs/devlog/              날짜별 상세 기록 (하루에 한 파일. 코드·방식 차이·이유까지)
docs/week1.md             첫 주 체크리스트
docs/explainer.html       처음 보는 사람용 설명 페이지 (움직이는 모형 포함, https://claude.ai/artifact/ACFZMmuQmAq37w99JFPhWG)
docs/sampling-cctv.html   상위 사용자 기준 비교 관제실 페이지 (https://claude.ai/artifact/NyZpqvgoGM1rBPfNsxXX93)
```

## 명령
- 테스트: `make test` (브로커 없이 실행. 새 순수 로직에는 테스트를 같이 추가)
- 시뮬레이션 재현: `make sim`
- 기본 구성 실행: `make up-core` / 종료: `make down`

## 현재 단계와 다음 할 일
- 단계: 1단계 (환경·재생기·데이터 준비, ~11/8)
- 다음: E1 기준선 — **홈랩에서, 병렬 2** (ADR-0026). EC2 Terraform은 준비만 해 둠 (apply는 주인에게 먼저 묻는다)
- **홈랩에서 검증 도구를 돌릴 때**: 운영 중인 `data-brain`(Dativus용)이 있다. 반드시 `BENCH_PROJECT=e1bench` 등으로
  따로 띄운다 (`docker-compose.homelab-bench.yml` 머리 주석). 도구의 `guard()`가 운영 스택이면 멈춘다
- ClickHouse 적재는 실제 데이터로 확인 완료 (2026-10-19, ADR-0016)
- **검증 도구를 만들 때**: 실패를 삼키지 말고(종료 코드 확인), 기다림은 '출력'과 '읽은 건수'가
  둘 다 멈춘 뒤에 끝내고, 조건이 안 되면 '판정 불가'로 쓴다 (ADR-0016). 검증 중에는 스택을 조회만 한다
- 검문소: 12/6 E1 기준선 → 1/31 H1·H2 검증 → 2/28 기능 동결 → 3/28 완성

## 작업 규칙
- 코드 주석과 문서는 한국어
- 추측한 값은 추측이라고 적는다 (예: 이미지 태그, 메모리 추정치)
- 결정을 바꾸면 `docs/adr/`에 새 기록을 추가하고 기획서도 갱신 요청
- 실험 결과 수치는 3회 반복 중앙값과 범위로 기록
- **단, 거르기 결과에 달린 지표는 소금을 바꿔야 독립 반복이 된다** (ADR-0018, 0022).
  `keep()`은 고정 해시라 다시 돌려도 **같은 사용자가 남는다**. 실측: 소금 고정 3회의 범위는
  0.19%p, 소금을 바꾼 3회는 **2.15%p** (11배). 전체 흐름은 `verify_full_flow.py run ... <소금>`,
  오프라인은 `f"{u}@{salt}"` 방식 (`compare_heavy.py`, `test_interval.py`)
- **여러 분을 묶어 본 오차 범위는 `interval_over_span`을 쓴다** (ADR-0021).
  칸별 흔들림 합을 그냥 더하면 30분에서 적중률이 26%로 떨어진다 (보정 후 93.8%)
- **오차는 '있는 칸만'과 '전체 정답 기준'을 모두 적는다.** 하나만 내면 낙관적인 쪽을 고르게 된다 (ADR-0018)
