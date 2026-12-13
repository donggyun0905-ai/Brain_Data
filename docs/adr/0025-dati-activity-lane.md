# ADR-0025: Dati 창·탭 사용 구간 경로 추가

- 날짜: 2026-12-13 / 상태: 채택

## 상황
Dativus의 데스크톱 캐릭터 Dati가 "30분 전에 보던 탭", "오늘 오래 작업하던 Claude 띄워줘"를 하려면
사용자가 어느 창·탭을 언제부터 언제까지 봤는지 알아야 한다. 이 기록은 대화(ADR-0024)와 함께
AI가 사용자의 하루를 기억하는 재료가 된다 ("오늘은 Dati 작업 2시간, 영상 30분").

## 결정
- Dati가 맨 앞 창·탭이 바뀔 때마다 끝난 구간을 Dativus `POST /api/v1/activity/segments`로 보내고,
  Dativus가 토픽 `dativus.activity`(키 workspace_id, wire 머리말 5칸)로 발행한다
- 본문 v=1: `{v, workspace_id, user_id, app, title, host, category, profile, browser, start_ms, end_ms}`.
  주소는 사이트 이름(host)만, 페이지 본문은 보내지 않는다. 15초 미만으로 스친 창은 Dati가 버린다
- event_ms = end_ms, event_id = uuid5(workspace|app|title|start_ms). 재전송해도 같은 id라 ReplacingMergeTree가 하나로 만든다
- **Flink를 거치지 않고 ClickHouse Kafka 엔진이 바로 읽는다** (`activity_q` LineAsString → MV → `activity_segments`)
  - 양이 적다: 한 사람이 하루 수백 건 (추측값, 5초 샘플·15초 미만 버림 기준)
  - 거르지 않는다: 구매 경로(원칙 1)처럼 항상 다 남긴다. 거를 일이 없으니 머리말 판단·비율 제어가 필요 없다
  - 본문 JSON 안의 탭은 `\t`로 이스케이프되므로 탭으로 나누면 정확히 5칸이다 (`tests/test_activity.py`)
- 하루 정리는 순수 함수 `activity/summary.py` (같은 창·탭끼리 합산, 1분 미만 제외, 한 줄 요약).
  `activity/summary_main.py`가 ClickHouse에서 읽어 출력한다
- "30분 전에 보던 탭" 찾기 자체는 Dati가 PC에 7일 가진 기록으로 바로 한다. Brain_Data는 하루 단위 정리를 맡는다

## 결과
- 토픽 1개(`dativus.activity`, 3파티션), ClickHouse 표 1개 + Kafka 엔진 표 + MV
- 쇼핑·대화 경로와 달리 Flink 작업이 없어 PC 메모리 부담이 거의 없다

## 다음 단계
1. PC에서 Dati → Dativus → Kafka → ClickHouse 한 바퀴 확인
2. ~~밤 수면 재생에서 하루 요약을 Dativus 장기 기억으로 넘기기~~ → 했음 (아래)
3. 양이 늘면(여러 사용자) Flink 경로로 옮기고 거르기 대상에 넣을지 다시 판단

## 하루 요약 → Dativus 장기 기억 (2026-12-13 추가)
- `activity/night.py`: 어제·오늘 구간을 워크스페이스·날짜별로 요약해 Dativus `POST /api/v1/memory/day`(X-Brain-Token)로 보낸다
- Dativus는 날짜당 SemanticFact(`daily_activity`, 내용 "[YYYY-MM-DD] …") 하나로 바꿔 쓴다. 그래서 여러 번 돌려도 되고,
  자정 전에 돈 오늘 요약은 다음 밤 완성본으로 덮인다. 상태 파일이 필요 없다
- 질문에 오늘·어제·그제·N일 전·요즘 같은 말이 있으면 Dativus가 그날 요약을 대화 기억에 같이 넣는다
- `make memory-night` 마지막 단계로 붙였다 (대화 되살리기 → 대화 통합 → 하루 활동 요약)
- 한 워크스페이스가 실패해도 나머지는 보내고, 종료 코드 1로 알린다 (ADR-0016: 실패를 삼키지 않는다)
