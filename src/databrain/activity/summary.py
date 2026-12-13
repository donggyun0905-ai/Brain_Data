"""
하루 활동 정리 (순수 함수, ADR-0025).

Dati가 보낸 창·탭 구간(activity_segments)을 하루 단위로 묶어
"어떤 일에 몇 분, 어디서 오래 있었나"를 만든다. 밤에 기억으로 넘길 한 줄 요약도 여기서 만든다.

- 같은 창·탭(app + host + title)끼리 시간을 더한다
- 구간이 겹치면(재전송 등) 같은 event_id는 ClickHouse ReplacingMergeTree가 하나로 만든다.
  여기서는 혹시 남은 겹침을 막으려고 같은 (app, title, start) 구간을 한 번만 센다
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field

LABELS = {"work": "작업", "ai_chat": "AI 대화", "video": "영상", "game": "게임", "other": "기타"}
MIN_ITEM_SEC = 60          # 하루 정리에서 1분 미만 창은 뺀다
OWN_APPS = {"dati", "dativus-desktop"}   # Dati 자기 창 (옛 버전이 보낸 기록이 남아 있을 수 있음)


@dataclass
class DaySummary:
    total_sec: float = 0.0
    by_category: dict[str, float] = field(default_factory=dict)
    top: list[dict] = field(default_factory=list)   # [{label, category, seconds}]

    def text(self, max_items: int = 5) -> str:
        """기억으로 넘길 한 줄 요약. 예: '작업 3시간 10분, AI 대화 1시간 · 오래 본 것: …'"""
        if self.total_sec < MIN_ITEM_SEC:
            return ""
        cats = sorted(self.by_category.items(), key=lambda kv: -kv[1])
        head = ", ".join(f"{LABELS.get(c, c)} {fmt_minutes(s)}" for c, s in cats if s >= MIN_ITEM_SEC)
        items = " / ".join(f"{t['label']}({fmt_minutes(t['seconds'])})" for t in self.top[:max_items])
        return f"{head} · 오래 본 것: {items}" if items else head


def fmt_minutes(sec: float) -> str:
    m = int(round(sec / 60))
    h, m = divmod(m, 60)
    if h and m:
        return f"{h}시간 {m}분"
    return f"{h}시간" if h else f"{m}분"


def item_label(row: dict) -> str:
    title = (row.get("title") or "").strip()
    where = row.get("host") or (row.get("app") or "").removesuffix(".exe")
    name = where.lower().split(".")[0]           # youtube.com → youtube (제목에 이미 있으면 안 붙인다)
    if title and where and name not in title.lower():
        return f"{title[:60]} [{where}]"
    return (title or where)[:70]


def summarize(rows: list[dict], top_n: int = 10) -> DaySummary:
    """rows: activity_segments 행 (app, title, host, category, start_ms 또는 start_at, seconds)"""
    seen = set()
    per_item: dict[tuple, dict] = {}
    by_cat: dict[str, float] = defaultdict(float)
    total = 0.0
    for r in rows:
        sec = float(r.get("seconds") or 0)
        if sec <= 0 or (r.get("app") or "").lower().removesuffix(".exe") in OWN_APPS:
            continue
        # 같은 구간(앱 + 시작 시각)은 한 번만. 진행 중 구간을 여러 번 보내도 제목이 바뀔 수 있어 제목은 빼고 본다
        key_once = (r.get("app"), r.get("start_ms") or r.get("start_at"))
        if key_once in seen:
            continue
        seen.add(key_once)
        cat = r.get("category") or "other"
        total += sec
        by_cat[cat] += sec
        k = (r.get("app"), r.get("host"), r.get("title"))
        it = per_item.setdefault(k, {"label": item_label(r), "category": cat, "seconds": 0.0})
        it["seconds"] += sec
    top = sorted((i for i in per_item.values() if i["seconds"] >= MIN_ITEM_SEC), key=lambda i: -i["seconds"])[:top_n]
    return DaySummary(total_sec=total, by_category=dict(by_cat), top=top)
