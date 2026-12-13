"""
밤 정리: 하루 활동 요약 → Dativus 장기 기억 (ADR-0025 다음 단계 2).

    BRAIN_SERVICE_TOKEN=... python -m databrain.activity.night --clickhouse http://localhost:8123 --dativus http://localhost:8000

1. ClickHouse activity_segments(FINAL)에서 어제와 오늘 구간을 읽는다
2. 워크스페이스·날짜별로 summary.summarize → 한 줄 요약
3. Dativus `POST /api/v1/memory/day`로 보낸다. Dativus는 날짜당 하나로 바꿔 쓰므로 여러 번 돌려도 된다
   (자정 전에 돌면 오늘 것이 중간 요약으로 들어가고, 다음 밤에 완성본으로 덮인다)

외부 패키지 없이 표준 라이브러리만 쓴다. make memory-night 마지막 단계로 돈다.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import sys
import urllib.parse

from databrain.activity.summary import summarize
from databrain.memory.sleep_main import Http, _http, ch_headers


def fetch_days(ch_url: str, days: list[dt.date], http: Http = _http) -> list[dict]:
    dlist = ", ".join(f"toDate('{d.isoformat()}')" for d in days)
    sql = ("SELECT workspace_id, toString(toDate(start_at)) AS day, app, title, host, category, "
           "toUnixTimestamp64Milli(start_at) AS start_ms, seconds "
           f"FROM databrain.activity_segments FINAL WHERE toDate(start_at) IN ({dlist}) FORMAT JSONEachRow")
    raw = http(f"{ch_url.rstrip('/')}/?{urllib.parse.urlencode({'query': sql})}", None, ch_headers())
    return [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]


def build_requests(rows: list[dict]) -> list[dict]:
    """(워크스페이스, 날짜)별 요약 요청. 요약이 비면(1분 미만) 보내지 않는다."""
    groups: dict[tuple[str, str], list[dict]] = {}
    for r in rows:
        groups.setdefault((r["workspace_id"], r["day"]), []).append(r)
    out = []
    for (ws, day), rs in sorted(groups.items()):
        text = summarize(rs).text()
        if text:
            out.append({"workspace_id": ws, "day": day, "summary": text})
    return out


def run(ch_url: str, dativus_url: str, token: str, days: list[dt.date], http: Http = _http) -> dict:
    reqs = build_requests(fetch_days(ch_url, days, http))
    sent = failed = 0
    for body in reqs:
        try:
            http(f"{dativus_url.rstrip('/')}/api/v1/memory/day", json.dumps(body, ensure_ascii=False).encode("utf-8"),
                 {"Content-Type": "application/json", "X-Brain-Token": token})
            sent += 1
        except Exception as e:  # 한 워크스페이스가 실패해도 나머지는 보낸다. 다음 밤에 다시 보내면 덮어쓴다
            failed += 1
            print(f"[activity-night] {body['workspace_id'][:8]}… {body['day']} 실패: {e}", file=sys.stderr)
    return {"summaries": len(reqs), "sent": sent, "failed": failed}


def main(argv=None) -> int:  # pragma: no cover - 실제 서버 필요
    ap = argparse.ArgumentParser()
    ap.add_argument("--clickhouse", default="http://localhost:8123")
    ap.add_argument("--dativus", default="http://localhost:8000")
    ap.add_argument("--today", default=dt.date.today().isoformat(), help="기준 날짜 (어제와 이날을 보낸다)")
    a = ap.parse_args(argv)
    token = os.environ.get("BRAIN_SERVICE_TOKEN", "")
    if not token:
        print("BRAIN_SERVICE_TOKEN이 필요해요", file=sys.stderr)
        return 2
    today = dt.date.fromisoformat(a.today)
    r = run(a.clickhouse, a.dativus, token, [today - dt.timedelta(days=1), today])
    print(f"[activity-night] 요약 {r['summaries']}개, 보냄 {r['sent']}, 실패 {r['failed']}")
    return 1 if r["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
