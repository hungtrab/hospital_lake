"""Synthetic Vietnamese display identity for a patient ID.

Every component (batch files, Kafka events, the website) derives the same name and
citizen-ID number from the patient ID alone, so one patient looks the same
everywhere and no identity table has to be stored or joined.

The values are fake on purpose:
- names are random combinations of common surnames, middle and given names; they
  ignore ``gender``, so some names read as the other gender;
- the 12-digit number has the shape of a Vietnamese citizen ID (CCCD) but starts
  with province code ``000``, which is not assigned to any province, so it can
  never be the number of a real person. It is not a key: about 1 in 2,000
  numbers repeats at a million patients.
"""

from __future__ import annotations

import hashlib

SURNAMES = ("Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Huỳnh", "Phan", "Vũ", "Võ", "Đặng",
            "Bùi", "Đỗ", "Hồ", "Ngô", "Dương", "Lý", "Đinh", "Mai", "Trịnh", "Lương")
MIDDLE = ("Minh", "Thanh", "Ngọc", "Hoàng", "Gia", "Bảo", "Khánh", "Hải", "An", "Phương",
          "Quang", "Kim", "Xuân", "Thu", "Hồng", "Nhật")
GIVEN = ("An", "Bình", "Châu", "Dương", "Giang", "Hà", "Hải", "Hạnh", "Hiếu", "Hoà",
         "Khánh", "Lâm", "Linh", "Minh", "Nam", "Ngân", "Nhi", "Phong", "Phúc", "Quân",
         "Sơn", "Tâm", "Thảo", "Thịnh", "Trang", "Trung", "Tú", "Tuệ", "Uyên", "Vy")
FAKE_PROVINCE = "000"


def _digest(patient_id: str) -> bytes:
    if not isinstance(patient_id, str) or not patient_id.strip():
        raise ValueError("patient_id must be a non-empty string")
    return hashlib.sha256(("hospitallake-identity/" + patient_id.strip()).encode()).digest()


def full_name(patient_id: str) -> str:
    d = _digest(patient_id)
    return f"{SURNAMES[d[0] % len(SURNAMES)]} {MIDDLE[d[1] % len(MIDDLE)]} {GIVEN[d[2] % len(GIVEN)]}"


def national_id(patient_id: str) -> str:
    number = int.from_bytes(_digest(patient_id)[8:16], "big") % 10**9
    return f"{FAKE_PROVINCE}{number:09d}"


def identity(patient_id: str) -> dict:
    return {"full_name": full_name(patient_id), "national_id": national_id(patient_id)}
