"""대화 기억 경로 테스트 (ADR-0007). 브로커 없이 실행."""
import pytest

from databrain import wire
from databrain.memory.route import route
from databrain.memory.salience import judge


# ---------- 기억할 가치 판단
@pytest.mark.parametrize("text, reason", [
    ("이거 꼭 기억해줘, 회의는 화요일이야", "remember"),
    ("그게 아니라 Postgres 쓰고 있어", "correction"),
    ("우리 팀은 React로 하기로 했어", "decision"),
    ("앞으로는 답을 짧게 해줘", "preference"),
    ("내 이름은 동균이야", "identity"),
    ("I prefer TypeScript over JavaScript", "preference"),
])
def test_core_memories(text, reason):
    s = judge(text)
    assert s.kind == "core"
    assert reason in s.reasons


@pytest.mark.parametrize("text", ["안녕", "고마워!", "ㅋㅋㅋ", "파이썬 리스트 정렬 방법 알려줘", ""])
def test_casual_turns(text):
    assert judge(text).kind == "casual"


def test_ai_text_is_not_user_fact():
    # AI가 "기억할게요"라고 해도 사용자 발화가 평범하면 core가 아니다
    assert judge("날씨 어때?", "기억해 둘게요, 항상 알려드릴게요").kind == "casual"


def test_multiple_signals_raise_score():
    assert judge("앞으로는 이렇게 하기로 했어, 기억해").score == 1.0


# ---------- 라우팅
def _raw(ws, eid, user, ai="답", ingest_ms=1_700_000_000_000):
    return wire.encode(ws, eid, ingest_ms, {"v": 1, "workspace_id": ws, "user_id": "u1",
                                           "agent": "general_agent", "ts": 1_700_000_000.0,
                                           "user": user, "ai": ai})


def test_core_always_kept_even_at_zero_rate():
    rec = route(_raw("ws1", "e1", "기억해줘: 나는 비건이야"), rate=0.0, now_ms=1_700_000_000_500)
    assert rec["kind"] == "core" and rec["weight"] == 1.0
    assert rec["workspace_id"] == "ws1" and rec["fresh_ms"] == 500
    assert rec["ts_ms"] == 1_700_000_000_000


def test_casual_dropped_at_zero_and_kept_at_full():
    raw = _raw("ws1", "e2", "파이썬 리스트 정렬 방법 알려줘")
    assert route(raw, rate=0.0) is None
    rec = route(raw, rate=1.0)
    assert rec["kind"] == "casual" and rec["weight"] == 1.0


def test_casual_weight_is_inverse_rate_and_sessions_stay_whole():
    kept = [ws for ws in (f"ws{i}" for i in range(2000))
            if route(_raw(ws, "a", "그냥 궁금해서"), rate=0.25) is not None]
    assert 300 < len(kept) < 700                                  # 약 25%
    # 같은 워크스페이스의 다른 턴도 같은 판단 (대화 흐름이 통째로 남음)
    for ws in kept[:50]:
        rec = route(_raw(ws, "b", "하나 더 궁금해"), rate=0.25)
        assert rec is not None and rec["weight"] == 4.0


def test_unknown_schema_version_rejected():
    raw = wire.encode("ws", "e", 0, {"v": 99, "user": "x"})
    with pytest.raises(ValueError):
        route(raw, rate=1.0)
