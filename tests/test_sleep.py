"""수면 재생 모형 교정 테스트 (ADR-0014). 브로커 없이 돌아간다.

정답을 아는 가짜 하루를 만들어(`synth`) 기록만 보고 원래 숫자를 되찾는지 본다.
가짜 하루의 처리 비용 모형은 시뮬레이터(`sim/compare_controllers.py`)와 같은 식을 쓴다.
"""
import pytest

from databrain.sleep.fit import Decision, fit_capacity, steps

CAP, FC = 10_000.0, 0.05


def synth(cap=CAP, fc=FC, arrivals=None, view_rates=None, cart_frac=0.05, dt=1.0):
    """정답 (cap, fc)로 돌아가는 가짜 하루의 판단 기록을 만든다."""
    bc = bv = 0.0
    rows = []
    for i, (a, kv) in enumerate(zip(arrivals, view_rates)):
        ac, av = a * dt * cart_frac, a * dt * (1 - cart_frac)
        qc, qv = bc + ac, bv + av                       # 지금 시각에 쌓여 있는 양
        rows.append(Decision(at_s=i * dt, in_cart_eps=ac / dt, in_view_eps=av / dt,
                             backlog_cart=qc, backlog_view=qv, cart=1.0, view=kv))
        q = qc + qv
        if q <= 0:
            bc = bv = 0.0
            continue
        cost = fc + (qc * 1.0 + qv * kv) / q            # 읽은 이벤트 하나당 작업량
        take = min(cap * dt / cost, q)
        f = take / q
        bc, bv = qc * (1 - f), qv * (1 - f)
    return rows


def burst_day(n=300):
    """앞 20초는 한가하고, 그 뒤는 처리 능력을 크게 넘는 유입. 통과 비율은 1.0에서 0.02까지 쓸어내린다."""
    arrivals = [2_000.0] * 20 + [60_000.0] * (n - 20)
    rates = [1.0] * 20 + [max(0.02, 1.0 - 0.98 * i / (n - 21)) for i in range(n - 20)]
    return synth(arrivals=arrivals, view_rates=rates)


# ---------- 뺄셈으로 읽은 수를 되찾는다
def test_steps_recovers_read_and_kept():
    rows = burst_day()
    st = steps(rows)
    assert len(st) == len(rows) - 1
    # 꽉 찬 구간에서는 작업량이 처리 능력과 같아야 한다
    sat = [s for s in st if s.backlog_start > s.arrivals]
    assert len(sat) > 100
    for s in sat[:50]:
        work = FC * s.read + s.kept
        assert work == pytest.approx(CAP, rel=1e-6)


# ---------- 기록만 보고 정답을 되찾는다
def test_fit_recovers_capacity_and_filter_cost():
    f = fit_capacity(burst_day())
    assert f.ok, f.reason
    assert f.capacity_eps == pytest.approx(CAP, rel=0.02)
    assert f.filter_cost == pytest.approx(FC, rel=0.05)
    assert f.r2 > 0.99


@pytest.mark.parametrize("cap,fc", [(1_250.0, 0.05), (10_000.0, 0.20), (40_000.0, 0.01)])
def test_fit_works_for_other_truths(cap, fc):
    n = 300
    arrivals = [2_000.0] * 20 + [cap * 8] * (n - 20)
    rates = [1.0] * 20 + [max(0.02, 1.0 - 0.98 * i / (n - 21)) for i in range(n - 20)]
    f = fit_capacity(synth(cap=cap, fc=fc, arrivals=arrivals, view_rates=rates))
    assert f.ok, f.reason
    assert f.capacity_eps == pytest.approx(cap, rel=0.03)
    assert f.filter_cost == pytest.approx(fc, rel=0.10)


# ---------- 믿을 수 없을 때는 믿지 않는다
def test_fit_refuses_when_never_saturated():
    n = 200
    rows = synth(arrivals=[500.0] * n, view_rates=[1.0] * n)     # 처리 능력에 한참 못 미치는 유입
    f = fit_capacity(rows)
    assert not f.ok and "꽉 찬 구간" in f.reason


def test_fit_refuses_when_rate_never_changes():
    """비율이 고정이면 읽은 수가 거의 일정해서 직선을 정할 수 없다."""
    n = 300
    rows = synth(arrivals=[2_000.0] * 20 + [60_000.0] * (n - 20), view_rates=[1.0] * n)
    f = fit_capacity(rows)
    assert not f.ok and "거의 일정" in f.reason


def test_fit_refuses_on_empty_or_short_log():
    assert not fit_capacity([]).ok
    assert not fit_capacity(burst_day()[:5]).ok


# ---------- 잡음이 있어도 크게 틀리지 않는다
def test_fit_tolerates_backlog_noise():
    """밀림 측정에 절대 오차를 섞는다. 밀림은 폭증 중 수백만까지 커지므로 비율 오차가 아니라
    '몇백 건 어긋남'이 실제 모습이다 (처리 위치 신호가 묵은 정도에서 온다. ADR-0008)."""
    import random
    rng = random.Random(7)
    noisy = [Decision(r.at_s, r.in_cart_eps, r.in_view_eps,
                      max(0.0, r.backlog_cart + rng.uniform(-300, 300)),
                      max(0.0, r.backlog_view + rng.uniform(-300, 300)), r.cart, r.view)
             for r in burst_day()]
    f = fit_capacity(noisy)
    assert f.ok, f.reason
    assert f.capacity_eps == pytest.approx(CAP, rel=0.15)


# ---------- 창 방식 추정기 (ADR-0017)
# 실제 기록에서는 1초 단위 뺄셈이 깨진다. 여러 초를 묶고, 기록에 남은 비율로 맞추는 방식.
from databrain.sleep.fit import effective_rate, fit_from_rates, rate_windows  # noqa: E402


@pytest.mark.parametrize("cap,fc", [(1_200.0, 0.05), (10_000.0, 0.05), (1_250.0, 0.20), (40_000.0, 0.01)])
def test_fit_from_rates_recovers_truth(cap, fc):
    n = 400
    arrivals = [2_000.0] * 20 + [cap * 8] * (n - 20)
    rates = [1.0] * 20 + [max(0.02, 1.0 - 0.98 * i / (n - 21)) for i in range(n - 20)]
    f = fit_from_rates(synth(cap=cap, fc=fc, arrivals=arrivals, view_rates=rates), window_s=20.0)
    assert f.ok, f.reason
    assert f.capacity_eps == pytest.approx(cap, rel=0.05)
    assert f.filter_cost == pytest.approx(fc, rel=0.15)
    assert f.r2 > 0.98


def test_window_read_telescopes_past_per_second_noise():
    """창 방식은 창 양 끝 밀림만 쓰므로, 중간 초의 밀림이 흔들려도 읽은 총수가 그대로다.

    1초 방식이 실제 기록에서 깨진 이유가 바로 이것이다 (초마다 음수를 0으로 깎으면 상쇄가 깨진다).
    """
    import random
    rng = random.Random(11)
    rows = burst_day()
    clean = rate_windows(rows, window_s=20.0)
    jittered = [Decision(r.at_s, r.in_cart_eps, r.in_view_eps,
                         max(0.0, r.backlog_cart + rng.uniform(-2000, 2000)),
                         max(0.0, r.backlog_view + rng.uniform(-2000, 2000)), r.cart, r.view)
                if 0 < i < len(rows) - 1 else r                      # 양 끝은 그대로 둔다
                for i, r in enumerate(rows)]
    noisy = rate_windows(jittered, window_s=20.0)
    # 창 경계가 아닌 초의 잡음은 읽은 총수에 영향이 거의 없다
    inner = [(a, b) for a, b in zip(clean, noisy)][1:-1]
    assert inner
    for a, b in inner:
        assert b.read == pytest.approx(a.read, rel=0.05)


def test_effective_rate_weights_by_queue_mix():
    d = Decision(0.0, 0.0, 0.0, backlog_cart=100.0, backlog_view=900.0, cart=1.0, view=0.1)
    assert effective_rate(d) == pytest.approx((100 * 1.0 + 900 * 0.1) / 1000)
    empty = Decision(0.0, 0.0, 0.0, 0.0, 0.0, 1.0, 0.5)
    assert effective_rate(empty) == pytest.approx(0.75)      # 큐가 비면 단순 평균


def test_fit_from_rates_refuses_without_enough_full_windows():
    n = 200
    rows = synth(arrivals=[500.0] * n, view_rates=[1.0] * n)      # 늘 한가함
    f = fit_from_rates(rows, window_s=20.0)
    assert not f.ok and "꽉 찬 창" in f.reason


# ---------- 처리 위치 방식 (ADR-0019)
# 읽은 수를 Δ(누적 처리 위치)로 직접 센다. 뺄셈이 없으므로 음수가 될 일이 없다.
from databrain.sleep.fit import (fit_from_processed,  # noqa: E402
                                 fit_from_processed_per_second, steps_from_processed)


def with_processed(rows, moving=1000.0):
    """가짜 하루에 '누적 처리 위치'를 실어 준다.

    정답을 알고 있으므로 1초 방식으로 구한 읽은 수를 누적해 위치를 만든다.
    `moving`은 소스가 거르기 단계보다 앞서 읽는 양 (ADR-0008 실측 약 1,000건)으로, 상수를 더해
    두면 차분에서 상쇄돼야 한다 — 그게 `steps_from_processed`가 이동 중인 양을 빼는 이유다.

    `signal="flink"`를 넣는다. 창 방식은 기준이 섞인 창을 버리므로 이게 없으면 창이 하나도 안 남는다
    (ADR-0019).
    """
    pc = pv = 0.0
    out = []
    for a, b in zip(rows, rows[1:]):
        dt = b.at_s - a.at_s
        rc = max(0.0, b.in_cart_eps * dt - (b.backlog_cart - a.backlog_cart))
        rv = max(0.0, b.in_view_eps * dt - (b.backlog_view - a.backlog_view))
        out.append(Decision(a.at_s, a.in_cart_eps, a.in_view_eps, a.backlog_cart, a.backlog_view,
                            a.cart, a.view, pc + moving, pv + moving, moving, moving, "flink"))
        pc, pv = pc + rc, pv + rv
    last = rows[-1]
    out.append(Decision(last.at_s, last.in_cart_eps, last.in_view_eps, last.backlog_cart,
                        last.backlog_view, last.cart, last.view, pc + moving, pv + moving,
                        moving, moving, "flink"))
    return out


@pytest.mark.parametrize("cap,fc", [(1_200.0, 0.05), (10_000.0, 0.05), (1_250.0, 0.20), (40_000.0, 0.01)])
def test_fit_from_processed_recovers_truth(cap, fc):
    n = 400
    arrivals = [2_000.0] * 20 + [cap * 8] * (n - 20)
    rates = [1.0] * 20 + [max(0.02, 1.0 - 0.98 * i / (n - 21)) for i in range(n - 20)]
    rows = with_processed(synth(cap=cap, fc=fc, arrivals=arrivals, view_rates=rates))
    f = fit_from_processed(rows, window_s=20.0)
    assert f.ok, f.reason
    assert f.capacity_eps == pytest.approx(cap, rel=0.05)
    assert f.filter_cost == pytest.approx(fc, rel=0.15)


def test_processed_window_equals_backlog_window(caplog):
    """창으로 묶으면 두 방식이 대수적으로 같은 값이다 (ADR-0019).

        유입 − Δ밀림 = Δ끝 − Δ(끝 − 처리 + 이동) = Δ(처리 − 이동)

    실제 기록에서도 창 13개의 차이가 최대 1.8건(0.00%)이었다. 그래서 처리 위치는
    창 방식에 **새 정보를 주지 않는다** — '근본 해법'이라던 기대가 틀린 지점이다.
    """
    rows = with_processed(burst_day())
    a = {w.start_s: w for w in rate_windows(rows, 20.0, use_processed=False)}
    b = {w.start_s: w for w in rate_windows(rows, 20.0, use_processed=True)}
    common = set(a) & set(b)
    assert len(common) >= 5
    for k in common:
        assert b[k].read == pytest.approx(a[k].read, rel=1e-6, abs=2.0)


def test_processed_window_drops_mixed_signal_windows():
    """`signal`이 섞인 창은 버린다. commit 줄의 처리 위치는 기준이 다르다 (ADR-0008, 0019)."""
    rows = with_processed(burst_day())
    mixed = list(rows)
    for i in range(100, 110):                    # 가운데 10초를 커밋 대비책으로 바꾼다
        r = mixed[i]
        mixed[i] = Decision(r.at_s, r.in_cart_eps, r.in_view_eps, r.backlog_cart, r.backlog_view,
                            r.cart, r.view, r.processed_cart, r.processed_view, 0.0, 0.0, "commit")
    assert len(rate_windows(mixed, 20.0, use_processed=True)) <            len(rate_windows(rows, 20.0, use_processed=True))


def test_processed_steps_never_go_negative():
    """1초 방식이 실제 기록에서 깨진 이유가 음수 읽은 수였다. 처리 위치 방식에는 그럴 자리가 없다."""
    rows = with_processed(burst_day())
    st = steps_from_processed(rows)
    assert st and all(x.read >= 0 for x in st)
    assert all(x.kept <= x.read + 1e-9 for x in st)       # 남긴 수는 읽은 수를 넘을 수 없다


def test_processed_is_robust_to_backlog_noise():
    """밀림에 큰 잡음을 섞어도 처리 위치 방식은 흔들리지 않는다 (밀림을 읽은 수에 쓰지 않으므로).

    같은 잡음에서 1초 방식은 거부당한다 (ADR-0017에서 실제 기록으로 겪은 것과 같은 모습).
    """
    import random
    rng = random.Random(5)
    clean = with_processed(burst_day())
    noisy = [Decision(r.at_s, r.in_cart_eps, r.in_view_eps,
                      max(0.0, r.backlog_cart + rng.uniform(-3000, 3000)),
                      max(0.0, r.backlog_view + rng.uniform(-3000, 3000)),
                      r.cart, r.view, r.processed_cart, r.processed_view,
                      r.moving_cart, r.moving_view, r.signal) for r in clean]
    f = fit_from_processed(noisy, window_s=20.0)
    assert f.ok, f.reason
    assert f.capacity_eps == pytest.approx(CAP, rel=0.15)
    # 같은 잡음에서 뺄셈 방식은 못 쓴다. 부호·범위 관문만으로는 통과하므로 r² 관문이 잡는다
    bad = fit_capacity(noisy)
    assert not bad.ok and "r²" in bad.reason, bad


def test_processed_skips_only_the_restart_step():
    """작업이 재시작해 위치가 되돌아간 구간 '하나만' 건너뛴다. 뒤 구간을 버리면 안 된다."""
    rows = with_processed(burst_day())
    half = len(rows) // 2
    broken = list(rows)
    broken[half] = Decision(rows[half].at_s, rows[half].in_cart_eps, rows[half].in_view_eps,
                            rows[half].backlog_cart, rows[half].backlog_view,
                            rows[half].cart, rows[half].view, 0.0, 0.0, 0.0, 0.0, "flink")  # 위치 0으로
    st_ok, st_broken = steps_from_processed(rows), steps_from_processed(broken)
    # 되돌아간 구간 그 자체와 그 앞 구간만 빠진다 (2개). 전체가 잘려 나가면 안 된다
    assert len(st_ok) - len(st_broken) <= 2, (len(st_ok), len(st_broken))
    assert len(st_broken) > len(st_ok) * 0.9


def test_processed_refuses_old_logs_without_the_column():
    f = fit_from_processed(burst_day())        # processed_* 가 없는 기록
    assert not f.ok and "processed_*" in f.reason
