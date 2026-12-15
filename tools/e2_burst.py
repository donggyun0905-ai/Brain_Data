"""E2 폭증 대응 (기획서, 가설 H1): 조절 없음 vs 항상성 제어기. 홈랩, 병렬 2 (ADR-0026).

H1: 폭증에서 우선순위 부하 차단으로 대시보드 신선도 p99 5초 이내를 지킨다 (조절 없음은 넘는다).

    CAP=3200 P=2 python tools/e2_burst.py data/sub/e1-1117 off 3 out.jsonl
    CAP=3200 P=2 python tools/e2_burst.py data/sub/e1-1117 on  3 out.jsonl
    (홈랩: BENCH_PROJECT=e1bench BENCH_BOOTSTRAP=localhost:39092 BENCH_REST=http://localhost:18081
           BENCH_COMPOSE_FILES=docker-compose.local.yml,docker-compose.homelab-bench.yml)

장면 (기본값, 환경변수로 바꿀 수 있음)
- 11/17 가장 바쁜 2시간을 10배속 → 평소 약 1,280건/초 (E1 기준선의 약 40%)
- 데이터 시각 1200~6000초를 다시 10배 (재생기 --burst) → 약 12,800건/초를 약 48초 (기준선의 약 4배)
  재생기의 폭증은 시간을 압축하므로 조회·장바구니·구매가 함께 빨라진다
- 제어기에는 CAP(E1 기준선)을 처리 능력으로 준다. off는 제어기를 띄우지 않는다 → 비율 1.0

시간 압축 없는 폭증 (2026-12-15 추가): --burst는 데이터 1분을 벽시계로 짧게 만들어 1분 창 닫힘 비용까지 키운다.
AMP를 주면 재생기 --amplify로 그 구간 이벤트를 복제해 부풀린다 (시간은 그대로). BURST=""로 압축 폭증을 끈다.
    SPEED=5 BURST= AMP=600,300,20 UNTIL=2400 ... e2_burst.py data/sub/e1-1117 on 3 out.jsonl
    → 평소 약 640건/초, 데이터 10분 지점부터 5분(벽시계 60초) 동안 약 12,800건/초, 데이터 40분에서 끝

재는 것: 조회·장바구니 신선도(agg_minute max_fresh_ms) p50/p99/최대, 구매 지연(purchase_minute max_fresh_ms) p99,
제어기 판단 기록의 조회·장바구니 비율 최저값, 작업 재시작 수
"""
from __future__ import annotations

import json
import os
import sys
import time

sys.path.insert(0, "src")
sys.path.insert(0, "tools")
from e1_baseline import failovers  # noqa: E402
from verify_clickhouse import ch, ch_reset, produced, submit_with_args, wait_pipeline  # noqa: E402
from verify_flink import reset  # noqa: E402
from verify_full_flow import controller, read_decisions, replay_with_burst  # noqa: E402

P = int(os.environ.get("P", "2"))
CAP = float(os.environ.get("CAP", "3200"))
SPEED = os.environ.get("SPEED", "10")
BURST = os.environ.get("BURST", "1200,4800,10") or None
AMP = os.environ.get("AMP", "")
UNTIL = os.environ.get("UNTIL", "")
REP0 = int(os.environ.get("REP0", "0"))      # 이어서 잴 때 회차(=소금)가 겹치지 않게
EXTRA = (["--amplify", AMP] if AMP else []) + (["--until", UNTIL] if UNTIL else [])


def q(table: str) -> dict:
    r = ch(f"SELECT count(), round(quantile(0.5)(max_fresh_ms)), round(quantile(0.99)(max_fresh_ms)), "
           f"max(max_fresh_ms) FROM databrain.{table} FINAL").split("\t")
    n = int(r[0])
    if n == 0:
        return {"칸": 0}
    return {"칸": n, "p50_s": round(float(r[1]) / 1000, 2), "p99_s": round(float(r[2]) / 1000, 2),
            "max_s": round(float(r[3]) / 1000, 2)}


def once(day: str, mode: str, rep: int) -> dict:
    reset()
    ch_reset()
    if mode == "on":
        controller(CAP, up=True)
    submit_with_args("vital_job", 1)
    submit_with_args("main_job", 2, "", f"e2-{rep}", parallelism=P)   # 소금을 실행마다 바꾼다 (ADR-0022)
    time.sleep(8)
    t0 = time.time()
    replay_with_burst(day, SPEED, BURST, EXTRA)
    wall = time.time() - t0
    sent = produced()
    waited = wait_pipeline(quiet_s=30)
    if mode == "on":
        controller(CAP, up=False)
        time.sleep(5)
    dec = read_decisions() if mode == "on" else []
    main_f, buy_f, fo = q("agg_minute"), q("purchase_minute"), failovers()
    res = {"mode": mode, "rep": rep, "P": P, "cap": CAP if mode == "on" else None, "speed": SPEED, "burst": BURST, "amp": AMP or None, "until": UNTIL or None,
           "sent": sent, "replay_s": round(wall, 1), "failovers": fo,
           "신선도": main_f, "구매 지연": buy_f,
           "H1_5s": main_f.get("p99_s", 1e9) <= 5.0 and fo == 0,
           "판단 수": len(dec), "조회 비율 최저": min((d.view for d in dec), default=None),
           "장바구니 비율 최저": min((d.cart for d in dec), default=None), "적재": waited}
    print(json.dumps(res, ensure_ascii=False), flush=True)
    return res


if __name__ == "__main__":
    day, mode, reps, out = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]
    for i in range(reps):
        r = once(day, mode, REP0 + i)
        with open(out, "a") as fp:
            fp.write(json.dumps(r, ensure_ascii=False) + "\n")
