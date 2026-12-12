"""대화 기억 레인 비율 계산 테스트 (ADR-0024)."""
from databrain.controller.memory_rate import MemoryModel, MemoryRate, compute_memory_rate

M = MemoryModel(capacity_tps=100, core_share=0.2)


def test_enough_capacity_keeps_everything():
    assert compute_memory_rate(M, 50, 0, MemoryRate()).casual == 1.0


def test_overload_cuts_casual_only_enough_for_core():
    r = compute_memory_rate(M, 300, 0, MemoryRate())
    # per = 0.9*100/300 = 0.3 → casual = (0.3-0.2)/0.8 = 0.125
    assert abs(r.casual - 0.125) < 1e-3 and r.version == 1
    # 기대 처리량 = core 전부 + casual 일부 ≈ 처리 능력의 90%
    used = 300 * (0.2 + 0.8 * r.casual)
    assert abs(used - 90) < 0.5


def test_backlog_counts_as_demand_and_floor_holds():
    r = compute_memory_rate(M, 100, 10_000, MemoryRate())
    assert r.casual == M.min_casual


def test_rise_is_slow_and_no_version_bump_when_unchanged():
    low = MemoryRate(casual=0.1, version=5)
    up = compute_memory_rate(M, 10, 0, low)
    assert up.casual == 0.2 and up.version == 6
    same = compute_memory_rate(M, 10, 0, MemoryRate(casual=1.0, version=7))
    assert same.version == 7
