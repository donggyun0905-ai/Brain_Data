"""H2(정직한 정확도)를 실제 파이프라인으로 잰다 — 홈랩, 병렬 2 (ADR-0015, ADR-0026).

    P=2 python tools/h2_live.py make
    P=2 python tools/h2_live.py run data/sub/h2-1117 20 0.5,0.2,0.1,0.05 2 out.jsonl
    (홈랩: BENCH_PROJECT=e1bench BENCH_BOOTSTRAP=localhost:39092 BENCH_REST=http://localhost:18081)

`tools/measure_h2.py`는 같은 코드를 파이썬 안에서 흉내 내 잰 것이고, `verify_clickhouse.py shed`는
6분짜리 작은 조각을 병렬 1로 한 번 본 것이다. 여기서는 **11/17 가장 바쁜 1시간**을 실제 스택
(Kafka → Flink 병렬 2 → ClickHouse)에 흘리고, 화면에 띄우는 `agg_minute_shown`을 DuckDB 정답과 대조한다.

조회 비율은 제어 메시지로 고정한다 (제어기가 움직이면 칸마다 비율이 달라 기준별로 나눠 보기 어렵다).
소금(salt)을 실행마다 바꿔 같은 사용자가 늘 같이 걸리지 않게 한다 (ADR-0022) → 실행 = 시도 한 번.

재는 것 (기획서 H2)
  ① 1분 칸의 95% 오차 범위가 정답을 품는 비율 (목표 95% 안팎)
  ③ 5분 단위 조회수 오차 — **창 전체 조회수**(모든 카테고리 합)의 추정과 정답의 상대 오차 p95
     (목표 3%, ADR-0015는 8% 제안. measure_h2의 '창 총량 오차'와 같은 정의)
  참고로 카테고리별 5분 칸 오차도 남긴다 — 작은 카테고리는 5분 합이 100을 겨우 넘어 오차가 크다 (기준 ③ 아님)
정답이 100건 미만인 칸은 화면에 띄울 값이 아니므로 뺀다 (measure_h2와 같은 기준). 마지막 1분은 닫히지 않아 뺀다.
"""
from __future__ import annotations

import json
import os
import statistics as st
import sys
import time

sys.path.insert(0, "src")
sys.path.insert(0, "tools")
from e1_baseline import failovers  # noqa: E402
from verify_clickhouse import ch, ch_reset, produced, replay, submit_with_args, truth, wait_pipeline  # noqa: E402
from verify_flink import B, reset  # noqa: E402

P = int(os.environ.get("P", "2"))
MIN_TRUE = 100
SLICE = ("data/sub/h2-1117", "2019-11-17", "14:00:00", "15:00:00")


def make() -> None:
    import duckdb
    out, day, a, b = SLICE
    os.makedirs(out, exist_ok=True)
    duckdb.sql(f"""COPY (SELECT * FROM read_parquet('data/parquet/2019-11/day={day}/*.parquet')
                   WHERE event_time >= '{day} {a}' AND event_time < '{day} {b}' ORDER BY event_time)
                   TO '{out}/data_0.parquet' (FORMAT parquet)""")
    n = duckdb.sql(f"SELECT count(*) FROM read_parquet('{out}/*.parquet')").fetchall()[0][0]
    print(f"만듦: {out} {n:,}건")


def set_rates(view: float) -> None:
    from confluent_kafka import Producer
    now = int(time.time() * 1000)
    pr = Producer({"bootstrap.servers": B})
    pr.produce("control.rates", key=b"rates", value=json.dumps(
        {"version": now, "cart": 1.0, "view": view, "at_ms": now}).encode())
    pr.flush()


def shown_view() -> dict:
    out = {}
    for line in ch("SELECT concat(event_type,'|',category_code), toUnixTimestamp(minute)*1000, "
                   "est_count, lo, hi, half_width, raw_count FROM databrain.agg_minute_shown "
                   "WHERE event_type='view'").splitlines():
        if line:
            k, m, e, lo, hi, hw, raw = line.split("\t")
            out[(k, int(m))] = (float(e), float(lo), float(hi), float(hw), int(raw))
    return out


def p95(xs: list[float]) -> float | None:
    return round(sorted(xs)[int(len(xs) * 0.95)] * 100, 1) if xs else None


def score(day: str) -> dict:
    t_main, _ = truth(day)
    last = max(m for _, m in t_main)
    want = {k: v for k, v in t_main.items() if k[1] != last and k[0].startswith("view|")}
    shown = shown_view()
    big = {k: v for k, v in want.items() if v >= MIN_TRUE}
    seen = [k for k in big if k in shown]
    hit = [k for k in seen if shown[k][1] <= big[k] <= shown[k][2]]
    err1 = [abs(shown[k][0] - big[k]) / big[k] for k in seen]
    rel = [shown[k][3] / big[k] for k in seen]
    # 5분: 같은 키의 1분 칸 5개를 더한다 (정답·추정 모두). 닫힌 칸만 쓴다
    t5, e5 = {}, {}
    for (k, m), v in want.items():
        b5 = (k, m // 300_000)
        t5[b5] = t5.get(b5, 0) + v
        e5[b5] = e5.get(b5, 0.0) + (shown[(k, m)][0] if (k, m) in shown else 0.0)
    big5 = [b for b, v in t5.items() if v >= MIN_TRUE]
    err5 = [abs(e5[b] - t5[b]) / t5[b] for b in big5]
    # 기준 ③: 창 전체 조회수. 1분이 다 차지 않은 5분 창(끝)은 뺀다
    tw = {1: {}, 5: {}}
    ew = {1: {}, 5: {}}
    nmin = {}
    for (k, m), v in want.items():
        for w, size in ((1, 60_000), (5, 300_000)):
            b = m // size
            tw[w][b] = tw[w].get(b, 0) + v
            ew[w][b] = ew[w].get(b, 0.0) + (shown[(k, m)][0] if (k, m) in shown else 0.0)
    mins = {m for _, m in want}
    full5 = {b for b in tw[5] if sum(1 for m in mins if m // 300_000 == b) == 5}
    werr = {w: [abs(ew[w][b] - tw[w][b]) / tw[w][b] for b in tw[w] if tw[w][b] >= MIN_TRUE
                and (w == 1 or b in full5)] for w in (1, 5)}
    kept = sum(shown[k][4] for k in seen)
    tot = sum(big[k] for k in seen)
    return {"칸(정답≥100)": len(big), "빠진 칸": len(big) - len(seen), "적중": len(hit), "센 칸": len(seen),
            "적중률%": round(len(hit) / len(seen) * 100, 1) if seen else None,
            "실제 통과율%": round(kept / tot * 100, 2) if tot else None,
            "1분 오차 중앙%": round(st.median(err1) * 100, 1) if err1 else None, "1분 오차 p95%": p95(err1),
            "평균 상대 반폭%": round(st.mean(rel) * 100, 1) if rel else None,
            "창총량 1분 오차들%": [round(x * 100, 2) for x in werr[1]],
            "창총량 5분 오차들%": [round(x * 100, 2) for x in werr[5]],
            "카테고리 5분 칸": len(big5), "카테고리 5분 오차 중앙%": round(st.median(err5) * 100, 2) if err5 else None,
            "카테고리 5분 오차 p95%": p95(err5)}


def once(day: str, speed: str, view: float, rep: int) -> dict:
    reset()
    ch_reset()
    set_rates(view)
    submit_with_args("vital_job", 1)
    submit_with_args("main_job", 2, "", f"h2-{view}-{rep}", parallelism=P)
    time.sleep(10)                       # 브로드캐스트 상태에 비율이 들어갈 틈
    t0 = time.time()
    replay(day, speed)
    wall = time.time() - t0
    sent = produced()
    waited = wait_pipeline(quiet_s=30)
    res = {"view_rate": view, "rep": rep, "P": P, "speed": speed, "replay_s": round(wall, 1), "sent": sent,
           "failovers": failovers(), **score(day), "적재": waited}
    print(json.dumps(res, ensure_ascii=False), flush=True)
    return res


if __name__ == "__main__":
    if sys.argv[1] == "make":
        make()
    else:
        day, speed, rates, reps, out = sys.argv[2], sys.argv[3], sys.argv[4], int(sys.argv[5]), sys.argv[6]
        for rep in range(reps):
            for v in (float(x) for x in rates.split(",")):
                r = once(day, speed, v, rep)
                with open(out, "a") as fp:
                    fp.write(json.dumps(r, ensure_ascii=False) + "\n")
