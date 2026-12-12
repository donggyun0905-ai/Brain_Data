"""
혼합 샘플링 (ADR-0003).

- 일반 사용자: 사용자 ID 해시로 거름 → 한 사람의 세션이 통째로 남거나 통째로 빠짐 (퍼널 왜곡 방지)
- 활동량 상위 사용자: 이벤트 단위로 거름 → 많이 보는 소수 때문에 총량이 흔들리는 문제 방지
- 겹치는 임계값: hash < rate 로 판단하므로 5%에 뽑힌 사용자는 10%에도 항상 포함된다.
  비율이 바뀌어도 이미 보던 사용자의 세션이 끊기지 않는다.
- 남긴 이벤트에는 그 순간의 비율을 함께 실어 보내, 집계 때 1/비율을 하나씩 더한다.
"""
from __future__ import annotations

import hashlib

_MAX = float(1 << 64)


def unit_hash(key: str) -> float:
    """문자열을 [0, 1) 구간의 고정된 값으로 바꾼다. 프로세스·재시작과 무관하게 항상 같다."""
    d = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(d, "big") / _MAX


def keep(user_id: str, event_id: str, rate: float, heavy: bool, salt: str = "") -> bool:
    """남길지 판단한다.

    salt: 실험을 **독립 표본으로 반복**할 때만 쓴다 (ADR-0022).
          `keep()`은 고정 해시라서 같은 자료를 다시 돌려도 **같은 사용자가 남는다.**
          그래서 전체 흐름을 3회 돌려도 표본 변동을 잴 수 없다 (ADR-0018에서 겪음).
          소금을 바꾸면 다른 사용자 집합이 뽑혀 반복이 독립이 된다.

          **비어 있으면 열쇠가 지금과 글자 하나까지 같다.** 운영 기본값은 빈 값이고,
          기존 측정값과의 비교가 끊기지 않는다 (`test_salt_empty_is_identical`로 고정).
    """
    if rate >= 1.0:
        return True
    if rate <= 0.0:
        return False
    if heavy:
        key = f"e:{user_id}:{event_id}" if not salt else f"e:{salt}:{user_id}:{event_id}"
    else:
        key = f"u:{user_id}" if not salt else f"u:{salt}:{user_id}"
    return unit_hash(key) < rate


def weight(rate: float) -> float:
    """호비츠-톰슨 가중치. 남긴 이벤트 하나가 대표하는 원래 이벤트 수."""
    if rate <= 0:
        raise ValueError("rate는 0보다 커야 함")
    return 1.0 / rate
