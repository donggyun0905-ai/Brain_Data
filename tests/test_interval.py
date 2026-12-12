"""오차 범위 적중률 테스트 (H2 기준 ①, ADR-0015). 브로커 없이 돌아간다.

'95% 구간이 실제값을 95% 안팎으로 포함하는가'를 몬테카를로로 센다.
거르기는 실제 코드(`sampling/hashing.keep`)를 그대로 쓰고, 정답은 만들 때부터 알고 있다.
"""
import pytest

from databrain.sampling.hashing import keep
from databrain.sampling.interval import (ClusterIndex, SpanFactor, interval,
                                          variance_part)

CELL = "view|electronics.smartphone"


def one_cell(users, rate, salt, heavy_users=frozenset()):
    """한 칸을 한 번 거른다. users = {사용자: 그 칸의 이벤트 수}.

    반환: (추정치, 모아 둔 흔들림, 실제값)
    `salt`는 시도마다 사용자 해시를 다르게 하려고 사용자 이름에 붙인다 (해시가 고정이라 그냥 돌리면 늘 같은 결과).
    """
    ci = ClusterIndex()
    est = var = 0.0
    truth = sum(users.values())
    for u, m in users.items():
        uid = f"{u}@{salt}"
        hv = u in heavy_users
        for e in range(m):
            if not keep(uid, f"e{e}", rate, heavy=hv):
                continue
            idx = ci.next(uid, CELL, 0, rate, hv)
            est += 1.0 / rate
            var += variance_part(rate, idx)
    return est, var, truth


def coverage(users, rate, trials=1200, heavy_users=frozenset()):
    hit = 0
    widths = []
    for t in range(trials):
        est, var, truth = one_cell(users, rate, t, heavy_users)
        iv = interval(est, var)
        hit += iv.lo <= truth <= iv.hi
        widths.append(iv.half_width)
    return hit / trials, sum(widths) / len(widths)


# ---------- 식이 맞는지 (작은 경우를 손으로 확인)
def test_variance_part_builds_squared_cluster_size():
    """묶음 i번째마다 2i-1을 더하면 합이 A²이다."""
    r = 0.25
    for a in range(1, 8):
        got = sum(variance_part(r, i) for i in range(1, a + 1))
        assert got == pytest.approx(a * a * (1 - r) / (r * r))


def test_heavy_events_are_their_own_cluster():
    ci = ClusterIndex()
    assert [ci.next("u1", CELL, 0, 0.1, heavy=True) for _ in range(5)] == [1, 1, 1, 1, 1]
    assert [ci.next("u2", CELL, 0, 0.1, heavy=False) for _ in range(5)] == [1, 2, 3, 4, 5]


def test_cluster_index_splits_by_window_and_rate():
    ci = ClusterIndex()
    assert ci.next("u", CELL, 0, 0.10, heavy=False) == 1
    assert ci.next("u", CELL, 0, 0.10, heavy=False) == 2
    assert ci.next("u", CELL, 0, 0.50, heavy=False) == 1       # 비율이 다르면 다른 묶음
    assert ci.next("u", CELL, 60_000, 0.10, heavy=False) == 1  # 창이 다르면 다른 묶음
    assert ci.next("u", CELL, 0, 0.10, heavy=False) == 3       # 분이 뒤섞여 와도 지난 창이 이어진다


def test_cluster_index_drops_old_windows():
    """오래된 창만 치운다 (기억이 끝없이 늘지 않게)."""
    ci = ClusterIndex(keep_windows=3)
    assert ci.next("u", CELL, 0, 0.1, heavy=False) == 1
    ci.next("u", CELL, 10 * 60_000, 0.1, heavy=False)          # 한참 뒤 창이 오면
    assert ci.next("u", CELL, 0, 0.1, heavy=False) == 1         # 옛 창은 잊혔다
    assert len(ci._n) == 2


def test_interval_is_zero_width_when_nothing_is_dropped():
    assert variance_part(1.0, 1) == 0.0
    iv = interval(500.0, 0.0)
    assert (iv.lo, iv.hi, iv.half_width) == (500.0, 500.0, 0.0)


def test_interval_clips_at_zero():
    assert interval(5.0, 100.0).lo == 0.0


# ---------- 적중률 (H2 기준 ①)
@pytest.mark.parametrize("rate", [0.5, 0.2, 0.1])
def test_coverage_for_user_hash_only(rate):
    """상위 사용자가 없는 칸. 긴 꼬리로 사용자마다 이벤트 수가 다르다."""
    users = {f"u{i}": 1 + (i % 7) for i in range(400)}
    cov, _ = coverage(users, rate)
    assert 0.90 <= cov <= 0.99, f"적중률 {cov:.3f}"


@pytest.mark.parametrize("rate", [0.5, 0.2, 0.1])
def test_coverage_with_heavy_users_mixed(rate):
    """상위 사용자 몇 명이 큰 몫을 차지하는 칸 (실제 모습에 가깝다)."""
    users = {f"u{i}": 1 + (i % 5) for i in range(300)}
    users.update({f"whale{j}": 200 for j in range(3)})
    cov, _ = coverage(users, rate, heavy_users={f"whale{j}" for j in range(3)})
    assert 0.90 <= cov <= 0.99, f"적중률 {cov:.3f}"


def test_naive_binomial_interval_is_too_narrow():
    """단순 이항 분산을 쓰면 구간이 좁아 적중률이 95%에 한참 못 미친다 (이 모듈이 필요한 이유)."""
    users = {f"u{i}": 1 + (i % 7) for i in range(400)}
    rate, hit = 0.1, 0
    for t in range(800):
        est, _, truth = one_cell(users, rate, t)
        naive_var = est * (1 - rate) / rate          # 모든 이벤트가 독립이라고 본 경우
        iv = interval(est, naive_var)
        hit += iv.lo <= truth <= iv.hi
    assert hit / 800 < 0.80, f"단순 분산 적중률 {hit / 800:.3f} (너무 높으면 이 테스트가 의미 없음)"


# ---------- 여러 분을 묶어 볼 때의 보정 (ADR-0015 결정 3, ADR-0018, ADR-0020 이후)
from databrain.sampling.interval import interval_over_span, span_factor  # noqa: E402


def multi_minute_cell(users_per_minute, minutes, rate, salt, heavy_users=frozenset()):
    """여러 분에 걸친 한 칸을 거른다. 반환: (추정치, 칸별 흔들림 합, 실제값, 사용자별 ΣA², 칸별 ΣA² 합).

    핵심: `keep()`은 분과 무관하게 사용자 해시 하나로 판단하므로 **한 사용자는 모든 분에서
    함께 들어오거나 함께 빠진다.** 그래서 분마다 따로 센 흔들림을 더하면 분산을 작게 본다.
    """
    ci = ClusterIndex(keep_windows=minutes + 2)
    est = var = 0.0
    truth = 0
    cell_sq = user_sq = 0
    for u, per_min in users_per_minute.items():
        uid = f"{u}@{salt}"
        hv = u in heavy_users
        total_for_user = 0
        for m in range(minutes):
            cell_sq += per_min * per_min            # 칸(분) 안에서 센 A²
            total_for_user += per_min
            for e in range(per_min):
                truth += 1
                if not keep(uid, f"{m}-{e}", rate, heavy=hv):
                    continue
                idx = ci.next(uid, CELL, m * 60_000, rate, hv)
                est += 1.0 / rate
                var += variance_part(rate, idx)
        user_sq += total_for_user * total_for_user  # 구간 전체에 걸친 A²
    return est, var, truth, user_sq, cell_sq


def test_span_factor_matches_measured_shape():
    """사용자가 매 분 같은 수를 보면 걸침 배수는 분 수와 같다 (A가 m배 → A²가 m²배, 칸 합은 m배)."""
    users = {f"u{i}": 3 for i in range(50)}
    _, _, _, user_sq, cell_sq = multi_minute_cell(users, 10, 1.0, 0)
    f = span_factor(cell_sq, user_sq, 10)
    assert f.factor == pytest.approx(10.0, rel=1e-6)
    assert f.window_minutes == 10


def test_span_factor_refuses_shrinking():
    with pytest.raises(ValueError):
        SpanFactor(window_minutes=5, factor=0.9)
    assert span_factor(100.0, 50.0, 5).factor == 1.0      # 1.0 아래로는 깎지 않는다


@pytest.mark.parametrize("rate", [0.5, 0.2, 0.1])
def test_span_correction_fixes_coverage(rate):
    """보정 없이 묶으면 적중률이 떨어지고, 걸침 배수를 곱하면 돌아온다."""
    users = {f"u{i}": 1 + (i % 5) for i in range(200)}
    minutes, trials = 10, 500
    hit_raw = hit_fixed = 0
    for t in range(trials):
        est, var, truth, user_sq, cell_sq = multi_minute_cell(users, minutes, rate, t)
        f = span_factor(cell_sq, user_sq, minutes)
        iv_raw = interval(est, var)
        iv_fix = interval_over_span(est, var, f)
        hit_raw += iv_raw.lo <= truth <= iv_raw.hi
        hit_fixed += iv_fix.lo <= truth <= iv_fix.hi
    raw, fixed = hit_raw / trials, hit_fixed / trials
    assert raw < 0.80, f"보정 없이도 적중률 {raw:.3f} → 이 테스트가 의미 없음"
    assert 0.90 <= fixed <= 0.995, f"보정 후 적중률 {fixed:.3f} (보정 전 {raw:.3f})"
    assert fixed > raw + 0.10


def test_one_minute_needs_no_correction():
    """1분 단위에서는 걸침이 거의 없다 (실측 1.01배). 보정해도 거의 같아야 한다."""
    users = {f"u{i}": 1 + (i % 5) for i in range(200)}
    _, _, _, user_sq, cell_sq = multi_minute_cell(users, 1, 0.1, 0)
    assert span_factor(cell_sq, user_sq, 1).factor == pytest.approx(1.0, rel=1e-9)
