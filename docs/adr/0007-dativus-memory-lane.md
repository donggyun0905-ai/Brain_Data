# ADR-0007: Dativus 대화 기억 경로 추가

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

## 다음 단계
1. 실제 Kafka·ClickHouse·Dativus를 띄워 끝까지 한 번 흘려 보기. 그 뒤 Dativus `MEMORY_CONSOLIDATION=sleep` 전환
2. 걸러진 casual 턴 재생: `replay.dativus.episodes`를 비율 1.0으로 다시 판단
3. 제어기에 대화 레인 추가
