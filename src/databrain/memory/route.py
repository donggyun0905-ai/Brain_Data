"""
대화 한 턴을 기억 저장소로 보낼지 정하고, 저장할 레코드를 만든다 (ADR-0024).

입력: Dativus가 `dativus.episodes`에 보낸 값
      (wire 머리말 `workspace_id ⇥ event_id ⇥ event_ms ⇥ ingest_ms ⇥ JSON`, user_id 자리에 workspace_id.
       event_ms = 대화 턴이 저장된 시각)
출력: ClickHouse `memory_episodes`에 넣을 dict, 거르면 None

- core   : 비율과 상관없이 항상 남긴다 (구매 경로와 같은 원칙)
- casual : 혼합 샘플링으로 거른다. 워크스페이스 해시로 판단해 한 대화 흐름이 통째로 남거나 빠지고,
           말이 많은 워크스페이스는 턴 단위로 거른다 (ADR-0003). 남긴 턴에는 1/비율 가중치를 싣는다.
- 걸러진 턴도 Kafka 7일 보관본에 남아 있어 밤 수면 재생 때 다시 볼 수 있다 (설계 원칙 7)

설계 원칙 2(머리말만 읽고 거르기)의 예외: 핵심 기억인지 알려면 본문 텍스트가 필요하므로
본문을 파싱한다. 대화 한 턴은 1KB 안팎이고 양도 쇼핑 이벤트보다 훨씬 적어 비용이 작다 (ADR-0024).

Flink 작업과 테스트가 같이 쓰도록 순수 함수로 둔다.
"""
from __future__ import annotations

import json
import time

from databrain import wire
from databrain.memory.salience import judge
from databrain.sampling.hashing import keep, weight

SCHEMA_VERSION = 1


def route(raw: str | bytes, rate: float, heavy: bool = False, now_ms: int | None = None) -> dict | None:
    h = wire.peek(raw)                     # 머리말만 먼저 읽는다
    _, body = wire.decode(raw)
    if body.get("v", 1) > SCHEMA_VERSION:
        raise ValueError(f"모르는 에피소드 스키마 버전: {body.get('v')}")
    s = judge(body.get("user", ""), body.get("ai", ""))
    if s.kind == "core":
        r = 1.0
    else:
        if not keep(h.user_id, h.event_id, rate, heavy):
            return None
        r = rate
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    return {
        "workspace_id": h.user_id,
        "event_id": h.event_id,
        "user_id": body.get("user_id", ""),
        "agent": body.get("agent", ""),
        "ts_ms": h.event_ms,
        "kind": s.kind,
        "score": s.score,
        "reasons": list(s.reasons),
        "weight": weight(r),
        "user_text": body.get("user", ""),
        "ai_text": body.get("ai", ""),
        "fresh_ms": now_ms - h.ingest_ms,
    }


def newer_control(current: str | None, incoming: str) -> str | None:
    """control.memory 신호 중 더 높은 버전만 받아들인다 (늦거나 순서가 바뀐 옛 신호 무시).
    받아들이면 새 JSON 문자열, 아니면 None. casual 비율은 0~1로 자른다."""
    msg = json.loads(incoming)
    cur_v = json.loads(current)["version"] if current else -1
    if int(msg.get("version", -1)) <= cur_v:
        return None
    msg["casual"] = max(0.0, min(1.0, float(msg.get("casual", 1.0))))
    return json.dumps(msg)
