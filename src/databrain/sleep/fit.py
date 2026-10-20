"""
수면 재생 2단계: 그날의 판단 기록에서 처리 능력 모형을 되찾는다 (ADR-0014).

제어기는 1초마다 `log.decisions`에 그 순간의 유입 속도·밀림·통과 비율을 남긴다
(`controller/main.py`). 그 기록만으로 다음 두 숫자를 되찾을 수 있다.

    capacity_eps : 무거운 처리 단계가 1초에 할 수 있는 작업량
    filter_cost  : 머리말만 읽고 거르는 판단 하나의 비용 (무거운 처리 1 대비)

ADR-0005는 `filter_cost`를 'E1에서 측정해 기획서 가정(5%)과 비교'하기로 미뤄 두었다.
이 방식이 맞으면 따로 측정하지 않아도 매일 밤 저절로 다시 맞춰진다.

## 어떻게 되찾는가
비용 모형은 시뮬레이터와 같다 (`sim/compare_controllers.py`의 `cost`).

    작업량 = filter_cost × 읽은 수 + 남긴 수

읽은 수는 기록에서 뺄셈으로 나온다. 밀림은 '들어온 것 − 읽은 것'이 쌓인 양이므로

    읽은 수(구간) = 그 구간에 들어온 수 − (구간 끝 밀림 − 구간 시작 밀림)

밀림이 쌓여 있는 동안에는 처리 단계가 늘 꽉 차 있으므로 작업량 = capacity다. 즉

    남긴 수 = capacity − filter_cost × 읽은 수

꽉 찬 구간의 점들을 (읽은 수, 남긴 수) 평면에 놓으면 **기울기 −filter_cost,
세로 절편 capacity인 직선** 위에 모인다. 그 직선을 찾으면 두 숫자가 한 번에 나온다.
통과 비율이 낮을 때는 같은 작업량으로 더 많이 읽으므로 점들이 오른쪽 아래로 퍼진다.
그 퍼짐이 바로 직선을 정할 수 있게 해 주는 정보다.

## 왜 그냥 최소제곱을 쓰지 않는가
작업량은 capacity를 넘을 수 없으므로 모든 점은 직선의 **아래쪽**에 있다.
꽉 차지 않은 순간이 섞이면 직선이 아래로 끌려 내려가 capacity를 낮게 본다.
그래서 읽은 수로 구간을 나눠 각 구간의 위쪽 분위수만 모아 직선을 맞춘다 (위쪽 외피).

## 믿을 수 없을 때는 믿지 않는다
점이 너무 적거나, 읽은 수가 거의 변하지 않아 직선을 정할 수 없거나, 기울기가 양수로
나오면(모형과 어긋남) `ok=False`로 돌려준다. 호출하는 쪽은 그 밤의 교정을 건너뛴다.

## 추정기가 세 개인 이유 (셋 다 남겨 둔다)
| 함수 | 읽은 수를 어떻게 구하나 | 상태 |
| --- | --- | --- |
| `fit_capacity` | 유입 − 밀림 증가 (1초 단위 뺄셈) | 실제 기록에서 35~38%가 음수 → 못 씀 (ADR-0017) |
| `fit_from_rates` | 여러 초를 묶어 뺄셈 + 기록된 비율 | 실제 기록에서 작동. 2026-10-19까지의 기본값 (ADR-0017) |
| `fit_from_processed` | **Δ(누적 처리 위치)** — 뺄셈 없음 | 2026-10-20 추가. 근본 해법 (ADR-0019) |

셋을 함께 돌려 결과가 어긋나는지 보는 것 자체가 **신호 품질을 알려 준다.**
처리 위치를 못 읽는 상황(Flink REST 장애)에서는 `fit_from_rates`가 대비책이 된다.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Decision:
    """`log.decisions` 한 줄. 측정값인 raw_backlog_*를 쓴다 (추측 항법으로 보정한 값이 아니라).

    processed_* / moving_* 는 2026-10-20에 추가됐다 (ADR-0019). 누적 처리 위치의 합이라
    `읽은 수 = Δ(처리 위치)`로 바로 구할 수 있다. 그 전에 쌓인 기록에는 없으므로 기본값은 None이다.
    """
    at_s: float
    in_cart_eps: float
    in_view_eps: float
    backlog_cart: float
    backlog_view: float
    cart: float
    view: float
    processed_cart: float | None = None
    processed_view: float | None = None
    moving_cart: float = 0.0
    moving_view: float = 0.0
    signal: str = ""          # 처리 위치를 어디서 읽었나: "flink" | "commit" | "" (모름)


@dataclass(frozen=True)
class Step:
    """기록 두 줄 사이의 한 구간. 모두 '초당'이 아니라 '그 구간 동안의 수'다."""
    dt_s: float
    read: float
    kept: float
    backlog_start: float
    arrivals: float


@dataclass(frozen=True)
class Fit:
    capacity_eps: float
    filter_cost: float
    n_steps: int          # 쓸 수 있었던 구간 수
    n_saturated: int      # 그중 꽉 찼다고 본 구간 수
    read_spread: float    # 꽉 찬 구간의 읽은 수 최대/최소 (1에 가까우면 직선을 정할 수 없다)
    r2: float
    ok: bool
    reason: str


def steps(rows: list[Decision]) -> list[Step]:
    """연속한 두 기록에서 구간별 (읽은 수, 남긴 수)를 만든다.

    구간 i는 rows[i]와 rows[i+1] 사이다.
    - 들어온 수는 rows[i+1]의 유입 속도를 쓴다 (그 값이 '지난 구간'을 잰 것이기 때문)
    - 적용된 비율은 rows[i]의 것을 쓴다 (제어기가 그 시각에 발행한 비율)
    """
    out: list[Step] = []
    for a, b in zip(rows, rows[1:]):
        dt = b.at_s - a.at_s
        if dt <= 0:
            continue
        for in_eps, bl_a, bl_b, rate in (
                (b.in_cart_eps, a.backlog_cart, b.backlog_cart, a.cart),
                (b.in_view_eps, a.backlog_view, b.backlog_view, a.view)):
            arrivals = max(in_eps, 0.0) * dt
            read = arrivals - (bl_b - bl_a)
            if read < 0:                       # 밀림이 줄어든 양보다 더 줄었다 = 측정 잡음. 버린다
                read = 0.0
            out.append(Step(dt, read, read * rate, bl_a, arrivals))
    # 경로별로 쪼갠 것을 구간별로 합친다 (작업량은 두 경로를 함께 쓴다)
    merged: list[Step] = []
    for i in range(0, len(out), 2):
        c, v = out[i], out[i + 1]
        merged.append(Step(c.dt_s, c.read + v.read, c.kept + v.kept,
                           c.backlog_start + v.backlog_start, c.arrivals + v.arrivals))
    return merged


def _line(pts: list[tuple[float, float]]) -> tuple[float, float, float]:
    """(기울기, 절편, r2). 점이 2개 미만이거나 x가 모두 같으면 기울기 0으로 돌려준다."""
    n = len(pts)
    if n < 2:
        return 0.0, (pts[0][1] if pts else 0.0), 0.0
    mx = sum(x for x, _ in pts) / n
    my = sum(y for _, y in pts) / n
    sxx = sum((x - mx) ** 2 for x, _ in pts)
    if sxx <= 0:
        return 0.0, my, 0.0
    slope = sum((x - mx) * (y - my) for x, y in pts) / sxx
    intercept = my - slope * mx
    sst = sum((y - my) ** 2 for _, y in pts)
    sse = sum((y - (slope * x + intercept)) ** 2 for x, y in pts)
    r2 = 1.0 - sse / sst if sst > 0 else 1.0
    return slope, intercept, r2


def _quantile(xs: list[float], q: float) -> float:
    s = sorted(xs)
    if len(s) == 1:
        return s[0]
    pos = q * (len(s) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def fit_line_from_steps(st: list[Step], label: str, min_backlog_s: float = 1.0, bins: int = 8,
                        q: float = 0.9, min_saturated: int = 30, min_spread: float = 1.2,
                        min_r2: float = 0.5) -> Fit:
    """구간 목록에서 (capacity, filter_cost)를 외피 직선으로 맞춘다.

    `steps`(뺄셈)와 `steps_from_processed`(Δ처리 위치)가 이 함수를 함께 쓴다.
    구간을 만드는 방법만 다르고, 맞추는 방법은 같기 때문이다.

    min_r2: 외피 직선이 점들을 이 정도는 설명해야 믿는다. **없으면 안 된다** —
            2026-10-20에 테스트가 잡았다: 밀림에 ±3,000 잡음을 섞으면 뺄셈 방식이 `ok=True`로
            capacity 12,494(정답 10,000), filter_cost 0.011(정답 0.05)을 돌려줬고 r²는 0.019였다.
            부호와 범위만 보면 '그럴듯한 거짓값'을 막을 수 없다.
    """
    # 꽉 찼는지는 '이미 쌓여 있던 것 중 못 읽고 남은 양'으로 본다.
    #   남은 양 = 구간 시작 밀림 - 읽은 수
    # 밀림 값 자체와 유입량을 비교하면 안 된다. 구간 시작 밀림에는 그 구간의 유입이 이미 들어 있어서,
    # 큐를 다 비운 한가한 순간도 '밀림 = 유입'이 되어 꽉 찬 것처럼 보인다 (2026-10-19 테스트로 발견)
    sat = [x for x in st
           if x.read > 0 and (x.backlog_start - x.read) >= min_backlog_s * (x.read / x.dt_s)]
    if len(sat) < min_saturated:
        return Fit(0.0, 0.0, len(st), len(sat), 0.0, 0.0, False,
                   f"[{label}] 꽉 찬 구간이 {len(sat)}개뿐 (필요 {min_saturated})")

    reads = [x.read / x.dt_s for x in sat]
    spread = max(reads) / min(reads) if min(reads) > 0 else float("inf")
    if spread < min_spread:
        return Fit(0.0, 0.0, len(st), len(sat), spread, 0.0, False,
                   f"[{label}] 읽은 수가 거의 일정 (최대/최소 {spread:.2f}) → 직선을 정할 수 없음")

    # 읽은 수 기준 같은 개수씩 구간을 나누고, 각 구간에서 '남긴 수가 위쪽 q번째인 구간 하나'를 집는다.
    # x는 평균, y는 분위수로 따로 집으면 안 된다. 남긴 수는 읽은 수가 적을 때 크므로,
    # 분위수로 집힌 y는 평균보다 작은 x의 것이어서 기울기가 완만해지고 filter_cost가 낮게 나온다
    # (2026-10-19 측정: 정답 0.05 → 0.0456, 0.20 → 0.179). 그래서 짝을 깨지 않고 통째로 집는다
    order = sorted(sat, key=lambda x: x.read / x.dt_s)
    size = max(1, len(order) // bins)
    pts: list[tuple[float, float]] = []
    for i in range(0, len(order), size):
        chunk = order[i:i + size]
        if len(chunk) < 2:
            continue
        by_kept = sorted(chunk, key=lambda x: x.kept / x.dt_s)
        pick = by_kept[min(len(by_kept) - 1, int(q * (len(by_kept) - 1) + 0.5))]
        pts.append((pick.read / pick.dt_s, pick.kept / pick.dt_s))
    slope, intercept, r2 = _line(pts)

    if slope >= 0:
        return Fit(0.0, 0.0, len(st), len(sat), spread, r2, False,
                   f"[{label}] 기울기가 음수여야 하는데 {slope:.4f} → 비용 모형과 어긋남")
    filter_cost = -slope
    if not (0.0 < filter_cost < 1.0) or intercept <= 0:
        return Fit(intercept, filter_cost, len(st), len(sat), spread, r2, False,
                   f"[{label}] 값이 범위를 벗어남 (filter_cost {filter_cost:.3f}, capacity {intercept:.0f})")
    if r2 < min_r2:
        return Fit(intercept, filter_cost, len(st), len(sat), spread, r2, False,
                   f"[{label}] 직선이 점들을 설명하지 못함 (r²={r2:.3f} < {min_r2}) → 잡음이 너무 크다")
    return Fit(intercept, filter_cost, len(st), len(sat), spread, r2, True, "ok")


def fit_capacity(rows: list[Decision], **kw) -> Fit:
    """1초 방식: 읽은 수를 '유입 − 밀림 증가' 뺄셈으로 구한다.

    실제 기록에서는 35~38%가 음수가 되어 쓸 수 없다 (ADR-0017). 비교 대상으로 남겨 둔다.
    """
    return fit_line_from_steps(steps(rows), "1초 뺄셈", **kw)


def steps_from_processed(rows: list[Decision]) -> list[Step]:
    """누적 처리 위치의 차이로 구간을 만든다 (ADR-0019). 뺄셈도 밀림도 쓰지 않는다.

        읽은 수(구간) = (구간 끝 처리 위치 − 이동 중인 양) − (구간 시작 처리 위치 − 이동 중인 양)

    이동 중인 양을 빼는 이유: 소스는 거르기 단계보다 약 1,000건 앞서 읽는다 (ADR-0008 실측).
    거르기 단계가 실제로 처리한 수를 세야 작업량 식과 맞는다.

    processed_* 가 없는 기록(2026-10-20 이전)에는 빈 목록을 돌려준다.
    """
    if not rows or rows[0].processed_cart is None:
        return []
    out: list[Step] = []
    for a, b in zip(rows, rows[1:]):
        dt = b.at_s - a.at_s
        if dt <= 0 or b.processed_cart is None or b.processed_view is None:
            continue
        read = kept = arrivals = 0.0
        back = False
        for pa, pb, ma, mb, rate, in_eps in (
                (a.processed_cart, b.processed_cart, a.moving_cart, b.moving_cart, a.cart, b.in_cart_eps),
                (a.processed_view, b.processed_view, a.moving_view, b.moving_view, a.view, b.in_view_eps)):
            r = (pb - mb) - (pa - ma)
            if r < 0:                      # 작업 재시작·토픽 재생성으로 위치가 되돌아갔다
                back = True
                break
            read += r
            kept += r * rate
            arrivals += max(in_eps, 0.0) * dt
        if back:
            continue                       # 그 구간만 건너뛴다 (뒤 구간은 그대로 쓴다)
        out.append(Step(dt, read, kept, a.backlog_cart + a.backlog_view, arrivals))
    return out


def fit_from_processed(rows: list[Decision], window_s: float = 20.0, **kw) -> Fit:
    """처리 위치 + 창 방식 (ADR-0019). 읽은 총수를 Δ(누적 처리 위치)로 직접 센다.

    1초 단위로 하면(`fit_from_processed_per_second`) 실제 기록에서 기울기가 양수로 나온다.
    처리 위치를 Flink REST 지표에서 읽는데 그 값이 묶음 단위로 뛰기 때문이다.
    창으로 묶으면 중간 요동이 상쇄된다.
    """
    if not rows or rows[0].processed_cart is None:
        return Fit(0.0, 0.0, 0, 0, 0.0, 0.0, False,
                   "[처리 위치] processed_* 칸이 없는 기록이다 (2026-10-20 이전)")
    return fit_from_rates(rows, window_s=window_s, use_processed=True, **kw)


def fit_from_processed_per_second(rows: list[Decision], **kw) -> Fit:
    """1초 단위 Δ(처리 위치). 비교용으로 남긴다 — 실제 기록에서는 기울기가 양수로 나왔다."""
    st = steps_from_processed(rows)
    if not st:
        return Fit(0.0, 0.0, 0, 0, 0.0, 0.0, False,
                   "[처리 위치 1초] processed_* 칸이 없는 기록이다")
    return fit_line_from_steps(st, "처리 위치 1초", **kw)


# ---------------------------------------------------------------------------
# 두 번째 추정기: 여러 초를 묶고, 기록에 남은 비율을 쓴다 (2026-10-19, ADR-0014 보강)
#
# 실제 기록에 위 방식을 돌렸더니 거부당했다. 원인은 잡음이 아니라 구조였다.
#   - 1초 단위로 `읽은 수 = 유입 − 밀림 증가`를 계산하면 355구간 중 131구간(37%)이 음수가 된다
#   - 꽉 찬 구간의 읽은 수 중앙값이 96/초인데 한 구간은 10,704까지 튄다
#   - Flink REST 처리 위치가 묶음 단위로 뛰어서 밀림이 한 초에 수천씩 움직이기 때문이다
#
# 고치는 생각 두 가지.
#   1) **여러 초를 묶으면 중간 요동이 상쇄된다.** 창 전체로 보면
#      읽은 총수 = 유입 총합 − (창 끝 밀림 − 창 시작 밀림) 이고, 중간 값은 식에서 사라진다
#      (1초마다 음수를 0으로 깎으면 이 상쇄가 깨진다. 그래서 깎기 전에 묶는다)
#   2) **남긴 수를 쓰지 않는다.** 꽉 찬 동안에는 작업량이 처리 능력이므로
#         읽은 수(초) = capacity / (filter_cost + 그 초의 실효 비율)
#      실효 비율은 큐에 쌓인 경로 비중으로 가중한 값이고, 비율과 밀림이 기록에 그대로 있다.
#      그러면 창마다
#         읽은 총수 R = capacity × Σ 1/(filter_cost + 실효 비율)
#      이 되어, 창이 여러 개면 capacity와 filter_cost를 최소제곱으로 맞출 수 있다.
#      filter_cost를 격자로 훑고, 그 값마다 capacity는 닫힌 식으로 바로 나온다.


def effective_rate(d: Decision) -> float:
    """그 초에 '읽은 이벤트 하나당 남긴 비율'. 큐에 쌓인 경로 비중으로 가중한다.

    시뮬레이터의 비용 식과 같다 (`sim/compare_controllers.py`의 `cost`):
        비용 = filter_cost + (장바구니 밀림 × 장바구니 비율 + 조회 밀림 × 조회 비율) / 전체 밀림
    """
    q = max(0.0, d.backlog_cart) + max(0.0, d.backlog_view)
    if q <= 0:
        return (d.cart + d.view) / 2.0
    return (max(0.0, d.backlog_cart) * d.cart + max(0.0, d.backlog_view) * d.view) / q


@dataclass(frozen=True)
class RateWindow:
    start_s: float
    secs: int                 # 묶은 초 수
    read: float               # 그 창에서 읽은 총수 (텔레스코핑으로 구함)
    rates: tuple[float, ...]  # 초마다의 실효 비율
    min_leftover: float       # 창 안에서 '쌓인 채 못 읽고 남은 양'의 최솟값 (꽉 찼는지 판단용)

    def s_of(self, filter_cost: float) -> float:
        """capacity 한 단위가 이 창에서 읽어 낼 수 있는 건수. R = capacity × s_of(fc)."""
        return sum(1.0 / (filter_cost + r) for r in self.rates)


def rate_windows(rows: list[Decision], window_s: float = 20.0,
                 use_processed: bool = False) -> list[RateWindow]:
    """기록을 window_s초짜리 창으로 묶는다.

    use_processed=False: 읽은 총수를 창 양 끝 **밀림**으로 구한다 (ADR-0017)
    use_processed=True : 읽은 총수를 창 양 끝 **누적 처리 위치**로 구한다 (ADR-0019)
        `읽은 총수 = (끝 처리 위치 − 끝 이동 중) − (시작 처리 위치 − 시작 이동 중)`
        밀림도 유입도 쓰지 않는다. 1초 단위 Δ는 Flink REST 지표가 묶음으로 뛰어 들쭉날쭉하지만,
        창으로 묶으면 중간 요동이 상쇄된다 (뺄셈 방식에서 창이 통했던 것과 같은 이유).

        **`signal`이 "flink"인 줄만 쓴다.** 섞이면 기준이 달라져 Δ가 엉뚱해진다:
        commit 줄의 처리 위치는 7~9초 묵은 커밋 위치이고(ADR-0008), 그 줄의 이동 중인 양은 0이다.
        경계를 넘는 창은 이동 중인 양만큼(실측 약 2,000건) 점프한다 (2026-10-20에 겪음)
    """
    out: list[RateWindow] = []
    i = 0
    while i < len(rows) - 1:
        j = i
        while j < len(rows) - 1 and rows[j + 1].at_s - rows[i].at_s < window_s:
            j += 1
        if j == i:
            break
        a, b = rows[i], rows[j]
        arrivals = 0.0                         # 창 동안 두 경로로 들어온 총 건수
        for k in range(i + 1, j + 1):
            dt = rows[k].at_s - rows[k - 1].at_s
            arrivals += (max(rows[k].in_cart_eps, 0.0) + max(rows[k].in_view_eps, 0.0)) * dt
        bl_a = max(0.0, a.backlog_cart) + max(0.0, a.backlog_view)
        bl_b = max(0.0, b.backlog_cart) + max(0.0, b.backlog_view)
        if use_processed:
            win = rows[i:j + 1]
            if any(r.signal != "flink" or r.processed_cart is None for r in win):
                i = j
                continue                       # 기준이 섞인 창은 버린다
            read = ((b.processed_cart - b.moving_cart) + (b.processed_view - b.moving_view)
                    - (a.processed_cart - a.moving_cart) - (a.processed_view - a.moving_view))
        else:
            read = arrivals - (bl_b - bl_a)
        rates = tuple(effective_rate(rows[k]) for k in range(i, j))
        # 꽉 찼는지는 '쌓인 채 못 읽고 남은 양'으로 본다:
        #   남은 양 = 그 초의 밀림 − 소스가 앞서 읽은 양(이동 중) − 그 초에 들어온 양
        #
        # 두 번 틀렸다.
        # 1) 밀림 값만 보면 안 된다 (2026-10-19). 기록된 밀림에는 그 초의 유입이 이미 들어 있어서,
        #    매초 큐를 다 비우는 한가한 하루도 '밀림 = 유입'이 되어 꽉 찬 것처럼 보였다
        # 2) **이동 중인 양도 빼야 한다** (2026-10-20, ADR-0023). `raw_backlog`는
        #    `끝 위치 − 처리 위치 + 이동 중`이라 소스가 앞서 읽은 양(실측 중앙 310~391건)이 섞여 있다.
        #    그걸 안 빼면 서 있는 '밀림' 중앙값이 376~596으로 보이지만, 빼면 **0**이다.
        #    즉 꽉 찼다고 본 창의 대부분이 실제로는 유입을 따라가고 있을 뿐이었다
        leftovers = []
        for k in range(i, j + 1):
            inflow = (max(rows[k].in_cart_eps, 0.0) + max(rows[k].in_view_eps, 0.0)) * (
                rows[k].at_s - rows[k - 1].at_s if k > 0 else 1.0)
            bl = max(0.0, rows[k].backlog_cart) + max(0.0, rows[k].backlog_view)
            moving = max(0.0, rows[k].moving_cart) + max(0.0, rows[k].moving_view)
            leftovers.append(bl - moving - inflow)
        if read > 0 and rates:
            out.append(RateWindow(a.at_s, j - i, read, rates, min(leftovers)))
        i = j
    return out


def fit_from_rates(rows: list[Decision], window_s: float = 20.0, min_windows: int = 5,
                   min_leftover: float = 100.0, min_r2: float = 0.5, use_processed: bool = False,
                   fc_grid: tuple[float, ...] = tuple(i / 1000 for i in range(5, 501, 5))) -> Fit:
    """창마다의 (읽은 총수, 비율 목록)으로 capacity와 filter_cost를 맞춘다.

    min_leftover: 창 안의 모든 초에서 '쌓인 채 못 읽고 남은 양'이 이 값 이상이어야 '꽉 찼다'고 본다.
                  한 번이라도 큐가 비면 그 창은 처리 능력이 아니라 유입이 읽은 수를 정하므로 버린다.
                  측정 잡음을 흡수하려고 0이 아니라 약간 큰 값을 기본으로 둔다
    """
    wins = [w for w in rate_windows(rows, window_s, use_processed) if w.min_leftover >= min_leftover]
    if len(wins) < min_windows:
        return Fit(0.0, 0.0, len(rows) - 1, len(wins), 0.0, 0.0, False,
                   f"꽉 찬 창이 {len(wins)}개뿐 (필요 {min_windows}). window_s를 줄이거나 폭증을 길게")
    best = None
    for fc in fc_grid:
        sw = [w.s_of(fc) for w in wins]
        den = sum(s * s for s in sw)
        if den <= 0:
            continue
        cap = sum(w.read * s for w, s in zip(wins, sw)) / den
        sse = sum((w.read - cap * s) ** 2 for w, s in zip(wins, sw))
        if best is None or sse < best[0]:
            best = (sse, cap, fc)
    sse, cap, fc = best
    mean_r = sum(w.read for w in wins) / len(wins)
    sst = sum((w.read - mean_r) ** 2 for w in wins)
    r2 = 1.0 - sse / sst if sst > 0 else 1.0
    spread = max(w.read for w in wins) / min(w.read for w in wins)
    if cap <= 0:
        return Fit(cap, fc, len(rows) - 1, len(wins), spread, r2, False, f"capacity가 {cap:.0f}")
    if fc >= fc_grid[-1] - 1e-9:
        return Fit(cap, fc, len(rows) - 1, len(wins), spread, r2, False,
                   f"filter_cost가 격자 끝({fc:.3f})에 붙었다 → 비용 모형과 어긋남")
    if r2 < min_r2:
        return Fit(cap, fc, len(rows) - 1, len(wins), spread, r2, False,
                   f"창 방식 직선이 점들을 설명하지 못함 (r²={r2:.3f} < {min_r2})")
    return Fit(cap, fc, len(rows) - 1, len(wins), spread, r2, True, "ok")
