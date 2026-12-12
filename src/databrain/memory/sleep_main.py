"""
대화 기억 수면 재생 실행기 (밤 배치, ADR-0007).

    BRAIN_SERVICE_TOKEN=... python -m databrain.memory.sleep_main \\
        --clickhouse http://localhost:8123 --dativus http://localhost:8000 --hours 24

1. ClickHouse에서 최근 N시간의 status='new' 기억을 읽는다
2. 워크스페이스별로 통합할 턴을 고른다 (sleep.select)
3. Dativus 장기 기억 통합 API를 부른다
4. 성공한 워크스페이스의 '고른 턴'만 status='consolidated'로 바꾼다. 실패하면 그대로 두어 다음 밤에 다시 시도한다

외부 패키지 없이 표준 라이브러리(urllib)로 HTTP를 쓴다. Airflow 등에서 매일 밤 실행하면 된다.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.parse
import urllib.request
from typing import Callable

from databrain.memory.sleep import DEFAULT_LIMIT, mark_consolidated, select, to_request

COLUMNS = ("workspace_id, event_id, user_id, agent, at, toUnixTimestamp64Milli(at) AS ts_ms, kind, score, "
           "reasons, weight, user_text, ai_text, fresh_ms, status")

Http = Callable[[str, bytes | None, dict], bytes]


def _http(url: str, data: bytes | None, headers: dict) -> bytes:  # pragma: no cover - 실제 서버 필요
    req = urllib.request.Request(url, data=data, headers=headers, method="POST" if data is not None else "GET")
    with urllib.request.urlopen(req, timeout=300) as resp:
        return resp.read()


def fetch_new(ch_url: str, hours: int, http: Http = _http) -> list[dict]:
    q = (f"SELECT {COLUMNS} FROM databrain.memory_episodes FINAL "
         f"WHERE status = 'new' AND at >= now() - INTERVAL {int(hours)} HOUR FORMAT JSONEachRow")
    raw = http(f"{ch_url}/?{urllib.parse.urlencode({'query': q})}", None, {})
    return [json.loads(line) for line in raw.decode("utf-8").splitlines() if line.strip()]


def write_consolidated(ch_url: str, rows: list[dict], http: Http = _http) -> None:
    if not rows:
        return
    q = "INSERT INTO databrain.memory_episodes FORMAT JSONEachRow"
    body = "\n".join(json.dumps(r, ensure_ascii=False) for r in mark_consolidated(rows)).encode("utf-8")
    http(f"{ch_url}/?{urllib.parse.urlencode({'query': q})}", body, {})


def run(ch_url: str, dativus_url: str, token: str, hours: int = 24, limit: int = DEFAULT_LIMIT,
        http: Http = _http) -> dict:
    picked = select(fetch_new(ch_url, hours, http), limit)
    summary = {"workspaces": 0, "turns": 0, "facts": 0, "failed": []}
    for ws, rows in picked.items():
        body = json.dumps(to_request(ws, rows), ensure_ascii=False).encode("utf-8")
        try:
            resp = json.loads(http(f"{dativus_url}/api/v1/memory/consolidate", body,
                                   {"Content-Type": "application/json", "X-Brain-Token": token}))
        except Exception as e:
            print(f"[sleep] {ws} 통합 실패 → 다음 밤에 다시 시도: {e}", file=sys.stderr)
            summary["failed"].append(ws)
            continue
        write_consolidated(ch_url, rows, http)
        summary["workspaces"] += 1
        summary["turns"] += len(rows)
        summary["facts"] += int(resp.get("facts", 0))
    return summary


def main() -> None:  # pragma: no cover - 실제 서버 필요
    ap = argparse.ArgumentParser()
    ap.add_argument("--clickhouse", default="http://localhost:8123")
    ap.add_argument("--dativus", default="http://localhost:8000")
    ap.add_argument("--hours", type=int, default=24)
    ap.add_argument("--limit", type=int, default=DEFAULT_LIMIT)
    args = ap.parse_args()
    token = os.environ.get("BRAIN_SERVICE_TOKEN", "")
    if not token:
        sys.exit("BRAIN_SERVICE_TOKEN 환경 변수가 필요합니다 (Dativus와 같은 값)")
    print(json.dumps(run(args.clickhouse, args.dativus, token, args.hours, args.limit), ensure_ascii=False))


if __name__ == "__main__":
    main()
