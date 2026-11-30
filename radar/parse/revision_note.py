"""The company's own description of an error corrected in a regular report (M5 step 2).

A 10-K that corrects prior-period figures without an amendment explains the error in a note
("Revision of previously issued financial statements", "Immaterial error correction",
"Out-of-period adjustment"). That text feeds the cause classifier and the explanation, as
the Item 4.02 section does for warnings. The cover-page check-box wording, which every 10-K
carries, is ignored.
"""

from __future__ import annotations

import re

from radar.parse.item402 import document_text

LIMIT = 4000
BEFORE, AFTER = 200, 1400  # characters kept around a match (notes read forward)
HEADING_BONUS = 3  # "Revision of Previously Issued Financial Statements" starts the note

_SIGNAL = re.compile(
    r"revision of (?:the )?(?:previously issued|prior[- ]period)"
    r"|revised (?:the )?(?:previously issued|prior[- ]period|its)"
    r"|immaterial (?:error|misstatement|correction)"
    r"|error correction|correction of (?:an |the |certain )?(?:immaterial )?errors?"
    r"|out[- ]of[- ]period (?:adjustment|error|correction)"
    r"|restatement of (?:the |our )?(?:previously issued|prior[- ]period)"
    r"|restated (?:the |its |our )?(?:previously issued|prior[- ]period)"
    r"|\bas previously reported|\bas revised|previously issued financial statements",
    re.I,
)
MAX_DIGITS = 0.12  # share of digits around a match above which it is a table, not prose
# cover page and controls boilerplate that every annual report contains
_BOILERPLATE = re.compile(
    r"reflect the correction of an error to previously issued financial statements"
    r"|recovery analysis of incentive-based compensation"
    r"|indicate by check mark",
    re.I,
)


def revision_note(raw: bytes, limit: int = LIMIT) -> str:
    """Up to ``limit`` characters around the passages that describe the correction, in
    document order; '' when the filing never describes one."""
    text = document_text(raw)
    spans: list[tuple[int, int, int]] = []  # (start, end, signal count)
    for m in _SIGNAL.finditer(text):
        context = text[max(0, m.start() - 200) : m.end() + 200]
        if _BOILERPLATE.search(context):
            continue
        around = text[max(0, m.start() - 150) : m.end() + 150]
        if sum(ch.isdigit() for ch in around) > MAX_DIGITS * len(around):
            continue  # a table header ("As Revised"), not the company's explanation
        heading = sum(w[:1].isupper() for w in m.group().split()) >= 2
        score = 1 + (HEADING_BONUS if heading else 0)
        start = m.start() if heading else max(0, m.start() - BEFORE)
        end = min(len(text), m.end() + AFTER)
        if spans and start <= spans[-1][1]:  # overlapping: merge
            s, _e, n = spans[-1]
            spans[-1] = (s, end, n + score)
        else:
            spans.append((start, end, score))
    best = sorted(spans, key=lambda s: -s[2])
    chosen, used = [], 0
    for s, e, _n in best:
        if used >= limit:
            break
        chosen.append((s, min(e, s + limit - used)))
        used += chosen[-1][1] - s
    parts = []
    for s, e in chosen:  # strongest passage first (usually the note itself)
        # trim to whole sentences where possible
        chunk = text[s:e]
        first = chunk.find(". ")
        if s > 0 and 0 <= first < 200:
            chunk = chunk[first + 2 :]
        last = chunk.rfind(". ")
        if e < len(text) and last > len(chunk) - 200:
            chunk = chunk[: last + 1]
        parts.append(chunk.strip())
    return " … ".join(parts)
