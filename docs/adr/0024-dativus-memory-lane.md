# ADR-0024: Dativus 대화 기억 경로 추가

- 날짜: 2026-12-12 / 상태: 채택

## 상황
Data Brain의 목표는 사람 뇌처럼 "무엇을 볼지 고르고, 밤에 정리하는" 데이터 처리다.
쇼핑 로그(REES46)는 이 구조를 시험하고 학습시키기 위한 데이터였다.
멀티 에이전트 챗봇 Dativus의 대화를 실제 입력으로 받아 AI의 기억 저장소 역할을 하게 한다.

## 결정
- 레포는 따로 두고 Kafka 토픽으로 연결한다. Python 버전(Dativus 3.11, 이 레포 3.12 고정)과 실행 환경이 달라서다
- 입력 토픽 `dativus.episodes`: 키 workspace_id, 값은 wire 머리말 형식 (머리말 user_id 자리에 workspace_id).
  본문 스키마와 발행 쪽 코드는 Dativus `docs/brain-data-integration.md`, `Dativus_Ai/database/brain_bus.py`
- 쇼핑 경로의 원칙을 대화에 그대로 옮긴다

| 쇼핑 경로 | 대화 기억 경로 |
| --- | --- |
| 구매: 절대 거르지 않음 | core(선호, 결정, 정정, 자기 정보, "기억해"): 항상 남김 |
| 조회·장바구니: 혼합 샘플링 | casual: 워크스페이스 해시 + 말 많은 워크스페이스는 턴 단위, 1/비율 가중치 |
| 걸러진 것도 보관 → 밤 재계산 | 걸러진 턴도 Kafka 7일 보관 → 수면 재생 때 다시 판단 |
| ClickHouse ReplacingMergeTree | `memory_episodes`, (workspace_id, event_id)로 덮어쓰기 |

- 출력 토픽 `memory.episodes` → ClickHouse `databrain.memory_episodes` (단기 기억, 해마)
- 수면 재생용 `replay.dativus.episodes`, `replay.memory.episodes` 토픽도 만든다

## 포기한 것 / 예외
- 설계 원칙 2(머리말만 읽고 거르기)의 예외: core인지 알려면 본문 텍스트가 필요하다.
  대화 한 턴은 1KB 안팎이고 양이 쇼핑 이벤트보다 훨씬 적어 본문 파싱 비용을 받아들인다
- 기억할 가치 판단은 지금 규칙 기반(`memory/salience.py`)이다. 점수·기준값(0.6)은 추측값이며,
  실제 대화에서 적중률을 재서 고친다. LLM 판단으로 바꿔도 입력·출력 형식은 유지한다
- casual 통과 비율은 지금 Flink 작업 인자로 고정한다. 다음 단계에서 control.rates 브로드캐스트에 대화 레인을 추가한다

## 대화 기억 수면 재생 (2026-12-12 추가)
- `memory/sleep_main.py`가 밤마다 `memory_episodes`(status='new')를 읽어 워크스페이스별로
  core 전부 + 가중치 큰 casual 순으로 최대 200턴(추측값)을 골라 Dativus `POST /api/v1/memory/consolidate`로 보낸다
- 성공한 워크스페이스의 고른 턴만 status='consolidated'로 덮어쓴다. 실패하면 그대로 두어 다음 밤에 재시도
- 인증은 공유 비밀 `BRAIN_SERVICE_TOKEN` (헤더 `X-Brain-Token`)
- 쇼핑 경로의 수면 재생(설계 원칙 8, Parquet → `replay.` 토픽)과 달리 처리 능력 모델이 아니라 기억 내용을 정리하므로
  ClickHouse를 직접 읽는다. 걸러진 casual 턴을 되살리는 재생은 아직 하지 않는다

## 걸러진 casual 되살리기와 제어기 대화 레인 (2026-12-12 추가)
- 되살리기: `memory_job.py rescue <시작> <끝>`이 Kafka 7일 보관본의 `dativus.episodes`를
  시각 기준으로 잘라(`KafkaOffsetsInitializer.timestamp`, `set_bounded`) 비율 1.0으로 다시 판단한다.
  같은 (workspace_id, event_id)로 다시 쓰므로 ReplacingMergeTree가 덮어쓴다. 낮에 남긴 턴은 가중치가 1.0으로 고쳐진다
- 구간 시작은 지난번 수면 재생이 끝난 시각(상태 파일). 이미 통합된 턴이 'new'로 돌아가지 않게 하려는 것이다. 최대 6일 전까지
- 쇼핑 경로처럼 Parquet → `replay.` 토픽을 쓰지 않은 이유: 대화량이 적어 Kafka 보관본을 바로 다시 읽는 편이 단순하다.
  7일보다 오래된 대화를 되살릴 일이 생기면 Iceberg 보관을 추가한다
- 제어기 대화 레인: `controller/memory_rate.py`. core는 항상 통과하므로 casual 비율만 계산한다.
  쇼핑 레인과 버전 번호가 섞이지 않게 별도 토픽 `control.memory`(compact)에 낸다.
  core 비중 0.2와 처리 능력은 추측값이며 실측으로 고친다. 제어기에 `--memory-capacity`를 주지 않으면 꺼져 있다

## PC 시험에서 고친 것 (2026-12-12)
- memory_job live의 시작 위치를 `committed_offsets(EARLIEST)`로. earliest면 다시 제출할 때 처음부터 읽어
  이미 통합한 턴이 'new'로 덮어써지고 밤에 또 통합됐다 (장기 기억 9 → 14개로 중복)
- salience에 user_fact 규칙 추가 (키워·다녀·준비 중·못 먹어·알레르기 등 사용자 생활 사실)

## 다음 단계
1. 실제 Kafka·Flink·ClickHouse·Dativus를 띄워 끝까지 한 번 흘려 보기. 그 뒤 Dativus `MEMORY_CONSOLIDATION=sleep` 전환
2. 기억 경로 처리 능력과 core 비중 실측
3. 수면 재생이 core 비중·처리 능력 같은 모델 값을 스스로 고치게 하기
