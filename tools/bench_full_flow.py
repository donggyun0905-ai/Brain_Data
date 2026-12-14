"""전체 흐름 처리량 (2026-12-14, ADR-0026). 메인·구매 작업 + 제어기 + ClickHouse 적재를 다 켠 채로
쌓인 것을 비우는 속도를 잰다. `bench_signals.py`는 Flink 메인 작업만 잰다.

제어기에는 capacity를 아주 크게 준다 → 거르지 않는다 (비율 1.0 유지를 판단 기록으로 확인).
그래야 '제어기가 허용한 속도'(ADR-0023)가 아니라 장비가 실제로 내는 속도가 나온다.

    P=2 python tools/bench_full_flow.py data/parquet/slice-1117-1400 out.jsonl 3
    (홈랩: BENCH_PROJECT=e1bench BENCH_BOOTSTRAP=localhost:39092 BENCH_REST=http://localhost:18081
           BENCH_COMPOSE_FILES=docker-compose.local.yml,docker-compose.homelab-bench.yml)

재는 것
- 처리량: 조회·장바구니 토픽 총량 / (첫 건이 들어온 때 → 메인 작업이 끝까지 읽은 때)
- ClickHouse까지: 첫 건 → 집계 행이 Flink가 내보낸 수만큼 ClickHouse에 들어온 때
- 판단 기록의 비율 최저값 (1.0이어야 거르지 않은 것)
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time

sys.path.insert(0, "src")
sys.path.insert(0, "tools")
from confluent_kafka import TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, OffsetSpec  # noqa: E402
from verify_clickhouse import agg_offsets, ch, ch_reset, submit_with_args  # noqa: E402
from verify_flink import B, ENV, reset, rest  # noqa: E402
from verify_full_flow import controller, read_decisions  # noqa: E402

P = int(os.environ.get("P", "1"))
NO_SHED = 1e9                     # 제어기가 '언제나 다 처리할 수 있다'고 믿게 → 비율 1.0
PARTS = [TopicPartition(t, p) for t, n in {"events.view": 12, "events.cart": 6}.items() for p in range(n)]


def main_offsets_query():
    """메인 작업의 소스 꼭짓점별 currentOffset 지표 이름 (파티션이 배정된 뒤에야 생긴다)."""
    while True:
        for j in rest("/jobs/overview")["jobs"]:
            if j["state"] != "RUNNING":
                continue
            vs = rest(f"/jobs/{j['jid']}")["vertices"]
            src = [v["id"] for v in vs if "Source: src_view" in v["name"] or "Source: src_cart" in v["name"]]
            if not src:
                continue
            q, n = {}, 0
            for v in src:
                ids = [m["id"] for m in rest(f"/jobs/{j['jid']}/vertices/{v}/metrics") if m["id"].endswith("currentOffset")]
                q[v] = ",".join(ids); n += len(ids)
            if n == len(PARTS):
                return j["jid"], q
        time.sleep(1)


def sample(adm, jid, q, rows, stop):
    while not stop.is_set():
        t0 = time.time()
        try:
            fe = adm.list_offsets({tp: OffsetSpec.latest() for tp in PARTS}, request_timeout=3)
            end = sum(v.result(timeout=3).offset for v in fe.values())
            cur = 0
            for v, ids in q.items():
                cur += sum(int(float(m["value"])) + 1 for m in rest(f"/jobs/{jid}/vertices/{v}/metrics?get={ids}")
                           if float(m["value"]) >= 0)
            rows.append({"t": t0, "end": end, "cur": cur})
        except Exception as e:  # 일시적인 조정자 오류 등
            print("재시도", e, flush=True)
        time.sleep(max(0, 0.25 - (time.time() - t0)))


def once(day: str, rep: int) -> dict:
    import subprocess
    reset()
    ch_reset()
    controller(NO_SHED, up=True)
    submit_with_args("vital_job", 1)
    submit_with_args("main_job", 2, "", "", parallelism=P)
    jid, q = main_offsets_query()
    time.sleep(8)                                  # 제어기가 첫 비율을 내보낼 틈
    adm = AdminClient({"bootstrap.servers": B})
    rows, stop = [], threading.Event()
    th = threading.Thread(target=sample, args=(adm, jid, q, rows, stop)); th.start()
    time.sleep(1)
    r = subprocess.run([sys.executable, "-m", "databrain.replayer.main", day, "--speed", "1000000", "--bootstrap", B],
                       capture_output=True, text=True, env=ENV, timeout=600)
    if r.returncode != 0:
        stop.set(); th.join()
        raise RuntimeError(f"재생 실패: {(r.stderr or r.stdout).strip()[-300:]}")
    print("재생:", r.stdout.strip()[-80:], flush=True)
    deadline = time.time() + 900
    while time.time() < deadline and not (rows and rows[-1]["end"] > 0 and rows[-1]["cur"] >= rows[-1]["end"]):
        time.sleep(1)
    stop.set(); th.join()
    total = rows[-1]["end"]
    t_start = next(x["t"] for x in rows if x["end"] > 0)
    t_read = next((x["t"] for x in rows if x["cur"] >= total), rows[-1]["t"])

    # ClickHouse: Flink 출력이 멈춘 뒤 그 수만큼 들어올 때까지. 창이 닫혀야 내보내므로 조용해질 때를 본다
    prev, quiet_since = None, time.time()
    while time.time() - quiet_since < 20:
        cur = agg_offsets()
        if cur != prev:
            prev, quiet_since = cur, time.time()
        time.sleep(1)
    want = {"agg_minute": prev["agg.minute"], "purchase_minute": prev["agg.purchase"]}
    t_ch = None
    for _ in range(300):
        got = {t: int(ch(f"SELECT count() FROM databrain.{t}")) for t in want}
        if all(got[t] >= want[t] for t in want):
            t_ch = time.time(); break
        time.sleep(1)
    controller(NO_SHED, up=False)
    time.sleep(5)
    dec = read_decisions()
    res = {"P": P, "rep": rep, "events": total, "proc_s": round(t_read - t_start, 2),
           "eps": round(total / (t_read - t_start)),
           "ch_rows": got, "flink_out": want,
           # ClickHouse 시각은 '출력이 20초 조용해진 뒤'부터 확인하므로 실제보다 늦게 잡힌다 (상한)
           "to_ch_s_upper": round(t_ch - t_start, 1) if t_ch else None,
           "decisions": len(dec), "min_view": min((d.view for d in dec), default=None),
           "min_cart": min((d.cart for d in dec), default=None)}
    print(json.dumps(res, ensure_ascii=False), flush=True)
    return res


if __name__ == "__main__":
    day, out, reps = sys.argv[1], sys.argv[2], int(sys.argv[3])
    for i in range(reps):
        r = once(day, i)
        with open(out, "a") as f:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
