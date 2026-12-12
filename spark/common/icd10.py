"""ICD-10 chapters, shared by the hospital model, the long-stay model and the website (no dependencies)."""
from __future__ import annotations

import re

# (first code, last code, name)
CHAPTERS = (("A00", "B99", "infectious"), ("C00", "D48", "neoplasms"), ("D50", "D89", "blood"),
            ("E00", "E90", "endocrine"), ("F00", "F99", "mental"), ("G00", "G99", "nervous"),
            ("H00", "H95", "eye_ear"), ("I00", "I99", "circulatory"), ("J00", "J99", "respiratory"),
            ("K00", "K93", "digestive"), ("L00", "L99", "skin"), ("M00", "M99", "musculoskeletal"),
            ("N00", "N99", "genitourinary"), ("O00", "O99", "pregnancy"), ("S00", "T98", "injury"),
            ("U00", "U99", "infectious"))


def category(code: str | None) -> str | None:
    """The three-character category of a code (``i21.4`` → ``I21``), or None without a usable code."""
    match = re.fullmatch(r"([A-Z][0-9][0-9A-Z])(\.?[0-9A-Z]{1,4})?", (code or "").strip().upper())
    return match[1] if match else None


def diagnosis_group(code: str | None) -> str:
    """Chapter of a code; ``other`` for the remaining chapters, ``unknown`` without a usable code."""
    head = category(code)
    if head is None:
        return "unknown"
    return next((name for first, last, name in CHAPTERS if first <= head <= last), "other")
