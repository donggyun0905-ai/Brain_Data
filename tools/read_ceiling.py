"""H1 진단: 가장 많이 거른 상태(조회 2%·장바구니 25%)로 고정했을 때 몇 건/초까지 신선도 5초를 지키나.

    P=2 python tools/read_ceiling.py data/sub/e1-1117 10,20,30,40 out.jsonl
    (홈랩: BENCH_PROJECT=e1bench BENCH_BOOTSTRAP=localhost:39092 BENCH_REST=http://localhost:18081)

E2(4배 폭증)에서 제어기가 조회를 바닥까지 깎았는데도 신선도 p99가 5초 안팎이었다. 원인 후보는 둘이다.
  가. 반응 지연 — 폭증이 시작되고 비율이 내려가기까지 쌓인 밀림
  나. 읽는 비용 — 버릴 이벤트도 Kafka에서 읽어 파이썬 작업자에서 판단한다 (제어기는 0.05로 가정, 실측 없음)
제어기 없이 비율을 처음부터 바닥으로 고정하면 '가'가 사라진다. 이때 버티는 유입이 읽기 한계다.

부하는 재생기 --amplify로 만든다 (시간 압축 없음, ADR 없음 — devlog 2026-12-15). 5배속 × 복제 k배,
데이터 10분(벽시계 2분)을 꾸준히 보낸다. 11/17 14시 평균 128건/초 → k=10이면 약 6,400건/초.
"""
from __future__ import annotations

import json
import os
import sys
import time

sys.path.insert(0, "src")
sys.path.insert(0, "tools")
from e1_baseline import failovers  # noqa: E402
from e2_burst import q  # noqa: E402
from verify_clickhouse import ch_reset, produced, submit_with_args, wait_pipeline  # noqa: E402
from verify_flink import B, reset  # noqa: E402
from verify_full_flow import replay_with_burst  # noqa: E402

P = int(os.environ.get("P", "2"))
VIEW = float(os.environ.get("VIEW", "0.02"))
CART = float(os.environ.get("CART", "0.25"))
SPEED = os.environ.get("SPEED", "5")
UNTIL = os.environ.get("UNTIL", "600")


def set_rates(view: float, cart: float) -> None:
    from confluent_kafka import Producer
    now = int(time.time() * 1000)
    pr = Producer({"bootstrap.servers": B})
    pr.produce("control.rates", key=b"rates", value=json.dumps(
        {"version": now, "cart": cart, "view": view, "at_ms": now}).encode())
    pr.flush()


def once(day: str, k: int) -> dict:
    reset()
    ch_reset()
    set_rates(VIEW, CART)
    submit_with_args("vital_job", 1)
    submit_with_args("main_job", 2, "", f"rc-{k}", parallelism=P)
    time.sleep(10)
    t0 = time.time()
    replay_with_burst(day, SPEED, None, ["--amplify", f"0,{UNTIL},{k}", "--until", UNTIL])
    wall = time.time() - t0
    sent = produced()
    n = sum(sent.values())
    waited = wait_pipeline(quiet_s=30)
    main_f, buy_f = q("agg_minute"), q("purchase_minute")
    res = {"k": k, "view": VIEW, "cart": CART, "P": P, "sent": sent, "replay_s": round(wall, 1),
           "in_eps": round(n / wall), "failovers": failovers(), "신선도": main_f, "구매 지연": buy_f,
           "ok_5s": main_f.get("p99_s", 1e9) <= 5.0, "적재": waited}
    print(json.dumps(res, ensure_ascii=False), flush=True)
    return res


if __name__ == "__main__":
    day, ks, out = sys.argv[1], sys.argv[2], sys.argv[3]
    for k in (int(x) for x in ks.split(",")):
        r = once(day, k)
        with open(out, "a") as fp:
            fp.write(json.dumps(r, ensure_ascii=False) + "\n")
