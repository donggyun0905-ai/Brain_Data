"""
대화 기억 레인의 통과 비율 계산 (ADR-0007). 쇼핑 레인의 예측형 제어(ADR-0002)와 같은 생각을 쓴다.

핵심 기억(core)은 비율과 상관없이 항상 통과하므로, 처리 능력이 모자라면 일반 대화(casual)만 줄인다.

  필요한 읽기 속도 R = 유입 속도 + 밀린 양 / 목표 밀림 시간
  읽은 턴 하나에 쓸 수 있는 처리량 per = 여유율 × 처리 능력 / R
  per = core 비중 × 1 + (1 - core 비중) × casual 비율  →  casual 비율을 구한다

core 비중은 낮 동안 실제 비율로 고쳐야 하는 값이다 (기본 0.2는 추측값). 수면 재생이 고칠 후보.
쇼핑 레인 버전 번호와 섞이지 않도록 별도 제어 토픽(control.memory)에 별도 버전으로 낸다.
"""
from __future__ import annotations

from dataclasses import dataclass, replace


@dataclass(frozen=True)
class MemoryModel:
    capacity_tps: float            # 기억 경로가 1초에 처리할 수 있는 턴 수 (실측 전, 추측해서 넣는다)
    core_share: float = 0.2        # 들어오는 턴 중 core 비율 (추측값)
    margin: float = 0.9
    target_lag_s: float = 2.0
    min_casual: float = 0.05
    max_rise: float = 0.10


@dataclass(frozen=True)
class MemoryRate:
    casual: float = 1.0
    version: int = 0


def compute_memory_rate(m: MemoryModel, in_tps: float, backlog: float, prev: MemoryRate) -> MemoryRate:
    need = max(in_tps, 0.0) + max(backlog, 0.0) / m.target_lag_s
    if need <= 0:
        casual = 1.0
    else:
        per = m.margin * m.capacity_tps / need
        cs = min(max(m.core_share, 0.0), 0.99)
        casual = (per - cs) / (1.0 - cs)
        casual = max(m.min_casual, min(1.0, casual))
    if casual > prev.casual:                    # 내릴 때는 즉시, 올릴 때는 천천히
        casual = min(casual, prev.casual + m.max_rise)
    changed = abs(casual - prev.casual) > 1e-3
    return replace(prev, casual=round(casual, 4), version=prev.version + 1 if changed else prev.version)
