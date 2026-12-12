"""
기억할 가치 판단 (ADR-0024).

쇼핑 경로에서 구매는 절대 거르지 않고 조회·장바구니만 거르듯이,
대화도 '핵심 기억'(core)은 항상 남기고 '일반 대화'(casual)만 몰릴 때 거른다.

핵심 기억으로 보는 것 (사람이 오래 기억하는 종류):
- preference : 사용자 선호·습관 ("나는 ~를 좋아해", "앞으로는 ~해줘")
- decision   : 결정·방향 ("~하기로 했어", "결정했다")
- correction : 정정 ("그게 아니라", "틀렸어") — 잘못 기억한 것을 고칠 기회
- identity   : 사용자 자신에 대한 사실 ("내 이름은", "나는 ~ 개발자야")
- user_fact  : 사용자 생활 사실 ("나는 고양이를 키워", "취업 준비 중이야")
- remember   : 명시적 요청 ("기억해줘")

지금은 규칙 기반이다. LLM 판단으로 바꿀 때도 이 함수의 입력·출력 형식은 유지한다.
점수와 기준값은 추측값이며, 실제 대화로 적중률을 재서 고친다.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field

CORE_THRESHOLD = 0.6

# (이유, 가중치, 정규식). 사용자 발화에서만 찾는다 (AI 답은 사용자의 사실이 아님).
_RULES: list[tuple[str, float, re.Pattern]] = [
    ("remember", 1.0, re.compile(r"기억해|잊지\s*마|remember|don'?t forget", re.I)),
    ("correction", 0.8, re.compile(r"그게\s*아니|아니\s*그거|틀렸|잘못\s*(알|말)|정정|actually,?\s|that'?s wrong", re.I)),
    ("decision", 0.7, re.compile(r"하기로\s*(했|함|결정)|결정했|정했어|정했다|we decided|i decided|let'?s go with", re.I)),
    ("preference", 0.7, re.compile(
        r"(좋아해|싫어해|선호|싫어|좋아)\b|앞으로(는)?\s|항상\s|매번\s|웬만하면|i (prefer|like|hate|love)|always\s|from now on",
        re.I)),
    ("identity", 0.7, re.compile(r"내\s*이름은|저는\s*\S+\s*(입니다|이에요|예요)|나는\s*\S+\s*(이야|야)\b|my name is|i'?m a\s", re.I)),
    # 사용자 자신의 생활 사실 ("나는 고양이를 키워", "데이터 엔지니어로 취업 준비 중이야", 2026-12-12 PC 시험에서 놓침)
    ("user_fact", 0.7, re.compile(
        r"(^|\s)(나는|저는|난|전|내가|제가|나|저)\s.*(키워|키우|살아|살고|다녀|다니|일해|일하|근무|준비\s*중|전공|공부\s*중|공부하고|하고\s*있어"
        r"|(못|안)\s*먹|알레르기|못\s*해|못\s*마셔)"
        r"|i (have|own|live|work|study)\s", re.I)),
    # 건강·식이 제약은 주어 없이 말해도 꼭 기억해야 한다 ("땅콩 알레르기 있어")
    ("user_fact", 0.8, re.compile(r"알레르기|알러지|채식|비건|당뇨|임신|복용\s*중|allerg", re.I)),
]

_GREETING = re.compile(r"^\s*(안녕|하이|ㅎㅇ|고마워|감사|ㅋ+|ㅎ+|ok|okay|thanks?|hi|hello)\W*\s*$", re.I)


@dataclass(frozen=True)
class Salience:
    kind: str                     # "core" | "casual"
    score: float                  # 0~1
    reasons: tuple[str, ...] = field(default_factory=tuple)


def judge(user_text: str, ai_text: str = "") -> Salience:
    """한 턴의 기억할 가치를 판단한다. 순수 함수."""
    text = (user_text or "").strip()
    if not text or _GREETING.match(text):
        return Salience("casual", 0.0, ())
    reasons: list[str] = []
    score = 0.0
    for name, w, pat in _RULES:
        if pat.search(text) and name not in reasons:     # 같은 이름의 규칙이 여럿이어도 한 번만
            reasons.append(name)
            score = max(score, w)
    if len(reasons) >= 2:                        # 여러 신호가 겹치면 조금 올린다
        score = min(1.0, score + 0.1)
    kind = "core" if score >= CORE_THRESHOLD else "casual"
    return Salience(kind, round(score, 3), tuple(reasons))
