"""Dati 창·탭 구간 (ADR-0025). 브로커 없이 실행."""
import json

from databrain import wire
from databrain.activity.summary import fmt_minutes, item_label, summarize


def seg(title, host="", app="msedge.exe", cat="work", start=0, sec=600):
    return {"app": app, "title": title, "host": host, "category": cat, "start_ms": start, "seconds": sec}


def test_dativus_message_splits_into_five_fields():
    # Dativus brain_bus.build_activity_message와 같은 형식. 본문 안의 탭은 JSON이 \t로 바꾼다
    body = {"v": 1, "workspace_id": "ws", "title": "탭\t들어간 제목", "start_ms": 1, "end_ms": 2}
    raw = wire.encode("ws", "e-1", 2, 3, body) if hasattr(wire, "encode") else None
    if raw is None:
        raw = "\t".join(["ws", "e-1", "2", "3", json.dumps(body, ensure_ascii=False)]).encode()
    line = raw.decode() if isinstance(raw, bytes) else raw
    parts = line.split("\t")
    assert len(parts) == 5, "ClickHouse MV는 탭으로 나눈 5칸을 기대한다"
    assert json.loads(parts[4])["title"] == "탭\t들어간 제목"


def test_summarize_groups_and_orders():
    rows = [
        seg("Dati 작업", "claude.ai", cat="ai_chat", start=1, sec=1800),
        seg("Dati 작업", "claude.ai", cat="ai_chat", start=2, sec=1200),
        seg("App.jsx - Visual Studio Code", app="Code.exe", start=3, sec=2400),
        seg("고양이 - YouTube", "youtube.com", cat="video", start=4, sec=300),
        seg("잠깐 본 창", start=5, sec=20),
        seg("Dati", app="Dati.exe", cat="other", start=6, sec=900),            # Dati 자기 창은 뺀다
        seg("Dati 작업", "claude.ai", cat="ai_chat", start=1, sec=1800),   # 재전송 중복
    ]
    s = summarize(rows)
    assert s.total_sec == 1800 + 1200 + 2400 + 300 + 20
    assert s.by_category["ai_chat"] == 3000
    assert [t["label"] for t in s.top] == ["Dati 작업 [claude.ai]", "App.jsx - Visual Studio Code", "고양이 - YouTube"]
    assert s.text().startswith("AI 대화 50분, 작업 40분, 영상 5분 · 오래 본 것: Dati 작업 [claude.ai](50분)")


def test_small_and_formatting():
    assert summarize([seg("x", sec=30)]).text() == ""
    assert fmt_minutes(3600) == "1시간" and fmt_minutes(3900) == "1시간 5분" and fmt_minutes(240) == "4분"
    assert item_label({"title": "", "app": "Code.exe"}) == "Code"


# ---------- 밤 정리: 하루 요약 → Dativus
def test_night_sends_one_summary_per_workspace_day():
    import datetime as dt
    from databrain.activity import night

    rows = [
        {"workspace_id": "w1", "day": "2026-12-12", **seg("Dati 작업", "claude.ai", cat="ai_chat", start=1, sec=3600)},
        {"workspace_id": "w1", "day": "2026-12-13", **seg("App.jsx", app="Code.exe", start=2, sec=1200)},
        {"workspace_id": "w2", "day": "2026-12-13", **seg("잠깐", start=3, sec=20)},     # 1분 미만 → 안 보냄
    ]
    calls = []

    def http(url, data, headers):
        calls.append((url, data, headers))
        if data is None:                                   # ClickHouse 조회
            assert "toDate('2026-12-12'), toDate('2026-12-13')" in urllib_unquote(url)
            assert headers.get("X-ClickHouse-User")
            return "\n".join(json.dumps(r, ensure_ascii=False) for r in rows).encode()
        if b"w1" in data and b"2026-12-13" in data:
            raise OSError("Dativus 잠깐 꺼짐")
        return b"{}"

    r = night.run("http://ch", "http://dativus", "tok", [dt.date(2026, 12, 12), dt.date(2026, 12, 13)], http)
    assert r == {"summaries": 2, "sent": 1, "failed": 1}
    posted = [json.loads(d) for u, d, h in calls if d is not None]
    assert posted[0] == {"workspace_id": "w1", "day": "2026-12-12",
                         "summary": "AI 대화 1시간 · 오래 본 것: Dati 작업 [claude.ai](1시간)"}
    assert all(h["X-Brain-Token"] == "tok" for u, d, h in calls if d is not None)


def urllib_unquote(url):
    import urllib.parse
    return urllib.parse.unquote_plus(url)
