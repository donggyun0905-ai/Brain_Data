"""E1 기준선 (기획서): 조절 없이(제어기 끔, 비율 1.0) 재생 속도를 올려 가며 신선도 p99를 잰다.
신선도 목표(p99 5초)를 지키는 최대 처리량이 이후 모든 실험의 부하 기준이 된다. 장비는 홈랩, 병렬 2 (ADR-0026).

    python tools/e1_baseline.py make                                   # 두 날의 가장 바쁜 2시간 자르기
    P=2 python tools/e1_baseline.py run data/sub/e1-1105 50,70,85 1 out.jsonl
    (홈랩: BENCH_PROJECT=e1bench BENCH_BOOTSTRAP=localhost:39092 BENCH_REST=http://localhost:18081)

신선도 = Flink가 이벤트를 처리한 시각 − 재생기가 Kafka에 넣은 시각 (`main_job`의 max_fresh_ms).
`agg_minute`의 (키, 분) 칸마다 그 칸에서 가장 늦은 값을 남기고, 칸들의 p99를 본다 (`verify_full_flow`와 같은 식).
과부하이면 밀림이 시간에 따라 쌓이므로 **구간 길이가 결과에 들어간다** → 같은 2시간 구간으로만 비교한다.
"""
from __future__ import annotations

import json
import os
import sys
import time

sys.path.insert(0, "src")
sys.path.insert(0, "tools")
from verify_clickhouse import ch, ch_reset, produced, replay, submit_with_args, wait_pipeline  # noqa: E402
from verify_flink import reset, rest  # noqa: E402

P = int(os.environ.get("P", "2"))
# 하루 중 가장 바쁜 2시간 (조회·장바구니 기준, 2026-12-14 계산): 11/5 평균 35건/초, 11/17 평균 128건/초
SLICES = {"data/sub/e1-1105": ("2019-11-05", "15:00:00", "17:00:00"),
          "data/sub/e1-1117": ("2019-11-17", "14:00:00", "16:00:00")}


def make() -> None:
    import duckdb
    for out, (day, a, b) in SLICES.items():
        os.makedirs(out, exist_ok=True)
        duckdb.sql(f"""COPY (SELECT * FROM read_parquet('data/parquet/2019-11/day={day}/*.parquet')
                       WHERE event_time >= '{day} {a}' AND event_time < '{day} {b}' ORDER BY event_time)
                       TO '{out}/data_0.parquet' (FORMAT parquet)""")
        n = duckdb.sql(f"SELECT count(*) FROM read_parquet('{out}/*.parquet')").fetchall()[0][0]
        print(f"만듦: {out} {n:,}건 ({day} {a}~{b})")


def fresh() -> dict:
    r = ch("SELECT count(), round(quantile(0.5)(max_fresh_ms)), round(quantile(0.99)(max_fresh_ms)), "
           "max(max_fresh_ms) FROM databrain.agg_minute FINAL").split("\t")
    return {"칸": int(r[0]), "p50_s": round(float(r[1]) / 1000, 2), "p99_s": round(float(r[2]) / 1000, 2),
            "max_s": round(float(r[3]) / 1000, 2)}


def failovers() -> int:
    """돌고 있는 메인 작업이 몇 번 다시 시작했는지. 0이 아니면 그 실행의 처리량·신선도는 믿지 않는다
    (2026-12-14: 85배속 1회가 집계 0행으로 끝남, 병렬 4에서도 재시작으로 무너짐)."""
    for j in rest("/jobs/overview")["jobs"]:
        if j["name"] == "databrain-main" and j["state"] == "RUNNING":
            return len(rest(f"/jobs/{j['jid']}/exceptions").get("exceptionHistory", {}).get("entries", []))
    return -1


def once(day: str, speed: float, rep: int) -> dict:
    reset()
    ch_reset()
    submit_with_args("vital_job", 1)
    submit_with_args("main_job", 2, "", "", parallelism=P)
    time.sleep(5)
    t0 = time.time()
    replay(day, str(speed))
    wall = time.time() - t0
    sent = produced()
    n = sent["events.view"] + sent["events.cart"]
    waited = wait_pipeline(quiet_s=30)
    f = fresh()
    fo = failovers()
    res = {"failovers": fo, "slice": day, "speed": speed, "rep": rep, "P": P, "events": n, "replay_s": round(wall, 1),
           "in_eps": round(n / wall), **f, "ok_5s": f["p99_s"] <= 5.0 and fo == 0 and f["칸"] > 0, "적재": waited}
    print(json.dumps(res, ensure_ascii=False), flush=True)
    return res


if __name__ == "__main__":
    if sys.argv[1] == "make":
        make()
    else:
        day, speeds, reps, out = sys.argv[2], [float(x) for x in sys.argv[3].split(",")], int(sys.argv[4]), sys.argv[5]
        for s in speeds:
            for i in range(reps):
                r = once(day, s, i)
                with open(out, "a") as fp:
                    fp.write(json.dumps(r, ensure_ascii=False) + "\n")
