"""
대화 기억 수면 재생: 오늘 쌓인 단기 기억에서 장기 기억으로 옮길 턴을 고른다 (ADR-0024).

사람이 잠자는 동안 그날 경험을 다시 떠올려 오래 남길 것만 정리하듯이,
밤마다 ClickHouse `memory_episodes`(status='new')를 워크스페이스별로 묶어 Dativus에 보낸다.

고르는 순서
1. core(선호·결정·정정·자기 정보·"기억해")는 모두
2. casual은 weight(=1/통과 비율)가 큰 것부터. 가중치가 크면 걸러진 비슷한 대화를 많이 대표한다
3. 워크스페이스당 최대 `limit`턴 (기본 200, 추측값. Dativus 쪽 상한과 같게 둔다)

순수 함수만 둔다. 실제 읽기·호출은 sleep_main.py.
"""
from __future__ import annotations

from collections import defaultdict

DEFAULT_LIMIT = 200


def select(rows: list[dict], limit: int = DEFAULT_LIMIT) -> dict[str, list[dict]]:
    """status='new' 행들을 워크스페이스별로 묶고, 통합할 턴을 골라 시간순으로 돌려준다."""
    by_ws: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        if r.get("status", "new") != "new" or not r.get("workspace_id"):
            continue
        by_ws[r["workspace_id"]].append(r)
    out: dict[str, list[dict]] = {}
    for ws, items in by_ws.items():
        core = [r for r in items if r.get("kind") == "core"]
        casual = sorted((r for r in items if r.get("kind") != "core"),
                        key=lambda r: (-(r.get("weight") or 1.0), -(r.get("ts_ms") or 0)))
        picked = (core + casual)[:limit]
        out[ws] = sorted(picked, key=lambda r: r.get("ts_ms") or 0)
    return out


def to_request(workspace_id: str, rows: list[dict]) -> dict:
    """Dativus POST /api/v1/memory/consolidate 요청 본문."""
    return {
        "workspace_id": workspace_id,
        "episodes": [{
            "event_id": r.get("event_id"),
            "ts_ms": r.get("ts_ms"),
            "kind": r.get("kind", "casual"),
            "score": r.get("score", 0.0),
            "user": r.get("user_text", ""),
            "ai": r.get("ai_text", ""),
        } for r in rows],
    }


def mark_consolidated(rows: list[dict]) -> list[dict]:
    """같은 (workspace_id, event_id)로 status만 바꾼 행. ReplacingMergeTree가 새 행으로 덮어쓴다."""
    return [{**{k: v for k, v in r.items() if k not in ("inserted_at", "ts_ms")}, "status": "consolidated"}
            for r in rows]


def rescue_window(last_sleep_end_ms: int | None, now_ms: int, max_hours: int = 24 * 6) -> tuple[int, int]:
    """걸러진 casual 턴을 되살릴 Kafka 구간 [시작, 끝).
    시작은 지난번 수면 재생이 끝난 시각. 처음이거나 너무 오래됐으면 Kafka 보관 기간(7일)보다
    짧은 max_hours(기본 6일) 전으로 자른다. 보관 기간 밖은 이미 지워졌기 때문이다."""
    floor = now_ms - max_hours * 3_600_000
    start = floor if last_sleep_end_ms is None else max(int(last_sleep_end_ms), floor)
    return min(start, now_ms), now_ms
