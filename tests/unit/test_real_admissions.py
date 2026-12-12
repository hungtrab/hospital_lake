"""Reader of the Brazilian admission files (SIH/SUS): unpacking, privacy and hospital choice."""
import datetime as dt
import struct

import pytest

from generators.real_admissions import dbc
from generators.real_admissions.prepare import (OUTPUT_FIELDS, admission, choose_hospitals, last_complete_month,
                                                months, ward_of)

FIELDS = (("CNES", 7), ("ESPEC", 2), ("IDENT", 1), ("CEP", 8), ("NASC", 8), ("N_AIH", 13), ("SEXO", 1),
          ("COD_IDADE", 1), ("IDADE", 2), ("DT_INTER", 8), ("DT_SAIDA", 8), ("DIAG_PRINC", 4), ("CAR_INT", 2),
          ("UTI_MES_TO", 3), ("DIAS_PERM", 5))
ROW = dict(CNES="2078015", ESPEC="03", IDENT="1", CEP="01234567", NASC="19600102", N_AIH="3524100000001", SEXO="3",
           COD_IDADE="4", IDADE="65", DT_INTER="20250310", DT_SAIDA="20250317", DIAG_PRINC="I214", CAR_INT="02",
           UTI_MES_TO="0", DIAS_PERM="7")


def dbf(rows, fields=FIELDS):
    size = 1 + sum(width for _, width in fields)
    head = struct.pack("<4sIHH20x", b"\x03\x19\x01\x01", len(rows), 32 + 32 * len(fields) + 1, size)
    for name, width in fields:
        head += name.encode().ljust(11, b"\0") + b"C" + bytes(4) + bytes([width]) + bytes(15)
    return head + b"\r", b"".join(b" " + "".join(row[n].ljust(w) for n, w in fields).encode() for row in rows)


def pack(data):
    """Store data as uncoded literals and the end code: the smallest valid PKWARE stream."""
    bits = [0] * 8 + [0, 1, 1, 0, 0, 0, 0, 0]                        # literals uncoded, dictionary 6
    for byte in data:
        bits += [0] + [byte >> i & 1 for i in range(8)]
    bits += [1] + [0] * 7 + [1] * 8                                  # length symbol 15, extra 255 = end
    bits += [0] * (-len(bits) % 8)
    return bytes(sum(bit << i for i, bit in enumerate(bits[k:k + 8])) for k in range(0, len(bits), 8))


def dbc_file(rows, fields=FIELDS):
    header, records = dbf(rows, fields)
    return header + b"\0\0\0\0" + pack(records)


def test_unpack_decodes_the_reference_example_of_zlib_blast():
    assert dbc.unpack(bytes.fromhex("00048224258f807f")) == b"AIAIAIAIAIAIA"


def test_unpack_fails_on_a_truncated_stream():
    with pytest.raises(ValueError, match="truncated"):
        dbc.unpack(pack(b"hello world")[:-3])


def test_records_returns_only_the_requested_columns():
    rows = list(dbc.records(dbc_file([ROW, dict(ROW, IDADE="40")]), ("CNES", "IDADE")))
    assert rows == [("2078015", "65"), ("2078015", "40")]


def test_records_fails_when_rows_are_missing():
    header, records = dbf([ROW, ROW])
    with pytest.raises(ValueError, match="rows"):
        list(dbc.records(header + b"\0\0\0\0" + pack(records[:-20]), ("CNES",)))


def test_admission_keeps_the_medical_facts_and_drops_personal_data():
    row = admission(ROW)
    assert row == dict(hospital="2078015", admitted_on=dt.date(2025, 3, 10), stay_days=7, age=65, gender="F",
                       diagnosis_code="I21", department="CARDIOLOGY", urgent=True)
    assert tuple(row) == OUTPUT_FIELDS
    assert not {"NASC", "CEP", "N_AIH"} & set(row) and "19600102" not in map(str, row.values())


@pytest.mark.parametrize("change", [
    dict(IDENT="5"),                                # follow-up claim of a long stay, not a new admission
    dict(ESPEC="02"), dict(ESPEC="07"),             # obstetrics, paediatrics: wards this hospital does not have
    dict(IDADE="15"), dict(COD_IDADE="3"),          # children
    dict(SEXO="9"), dict(DT_INTER="20250231"), dict(DT_SAIDA="20250301"), dict(DIAG_PRINC=""),
])
def test_admission_leaves_out_rows_the_model_cannot_use(change):
    assert admission({**ROW, **change}) is None


def test_age_of_people_over_a_hundred():
    assert admission(dict(ROW, COD_IDADE="5", IDADE="03"))["age"] == 103


def test_ward_follows_icu_days_specialty_and_diagnosis():
    assert ward_of("01", "I21", 2) == "ICU"
    assert ward_of("01", "I21", 0) == "SURGERY"
    assert ward_of("03", "I21", 0) == "CARDIOLOGY"
    assert ward_of("03", "J18", 0) == "INTERNAL_MEDICINE"


def test_planned_admissions_are_not_urgent():
    assert admission(dict(ROW, CAR_INT="01"))["urgent"] is False


def test_choose_hospitals_takes_the_largest_general_ones_up_to_the_target():
    full = dict(ICU=50, SURGERY=400, CARDIOLOGY=50, INTERNAL_MEDICINE=500)
    counts = {"a": full, "b": {k: 2 * v for k, v in full.items()}, "c": {"SURGERY": 9000}, "d": full}
    assert choose_hospitals(counts, days=10, per_day=250) == ["b", "a"]      # c has one ward only
    with pytest.raises(ValueError, match="admissions a day"):
        choose_hospitals(counts, days=10, per_day=1000)


def test_months_and_the_last_complete_one():
    assert months("2025-11", "2026-02") == ["2025-11", "2025-12", "2026-01", "2026-02"]
    assert last_complete_month("2026-02") == "2025-11"                       # bills arrive up to three months later
