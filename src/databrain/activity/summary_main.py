"""
하루 활동 정리 출력 (ADR-0025).

    python -m databrain.activity.summary_main --clickhouse http://localhost:8123 [--day 2026-12-13] [--workspace <id>]

ClickHouse activity_segments(FINAL)에서 그날 구간을 읽어 워크스페이스별로 정리해 출력한다.
외부 패키지 없이 표준 라이브러리(urllib)만 쓴다.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import urllib.parse
import urllib.request

from databrain.activity.summary import fmt_minutes, summarize, LABELS
from databrain.memory.sleep_main import ch_headers


def query(base: str, sql: str) -> list[dict]:
    url = f"{base.rstrip('/')}/?{urllib.parse.urlencode({'query': sql + ' FORMAT JSONEachRow'})}"
    # 기본 사용자가 꺼져 있어 인증 머리말이 없으면 401 (sleep_main과 같은 값)
    req = urllib.request.Request(url, headers=ch_headers())
    with urllib.request.urlopen(req, timeout=30) as r:
        return [json.loads(line) for line in r.read().decode("utf-8").splitlines() if line.strip()]


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--clickhouse", default="http://localhost:8123")
    ap.add_argument("--day", default=dt.date.today().isoformat(), help="지역 날짜 (ClickHouse 서버 시간대 기준)")
    ap.add_argument("--workspace", default="")
    a = ap.parse_args(argv)
    day = dt.date.fromisoformat(a.day)          # 형식 검사 겸 SQL에 넣기 전 정리
    where = f"toDate(start_at) = toDate('{day.isoformat()}')"
    if a.workspace:
        where += f" AND workspace_id = {json.dumps(a.workspace)}".replace('"', "'")
    rows = query(a.clickhouse, "SELECT workspace_id, app, title, host, category, "
                               "toUnixTimestamp64Milli(start_at) AS start_ms, seconds "
                               f"FROM databrain.activity_segments FINAL WHERE {where}")
    if not rows:
        print(f"{day}: 기록 없음")
        return 0
    by_ws: dict[str, list] = {}
    for r in rows:
        by_ws.setdefault(r["workspace_id"], []).append(r)
    for ws, rs in by_ws.items():
        s = summarize(rs)
        print(f"== {day} · workspace {ws[:8]}… · 합계 {fmt_minutes(s.total_sec)} ({len(rs)}구간)")
        for c, sec in sorted(s.by_category.items(), key=lambda kv: -kv[1]):
            print(f"  {LABELS.get(c, c):6s} {fmt_minutes(sec)}")
        for t in s.top:
            print(f"  - {t['label']}  {fmt_minutes(t['seconds'])}")
        print(f"  요약: {s.text()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
