from generators.identity import FAKE_PROVINCE, full_name, identity, national_id


def test_identity_is_deterministic_and_fake():
    assert identity("P00000001") == identity("P00000001")
    assert identity("P00000001") != identity("P00000002")
    number = national_id("MIMIC-P10001725")
    assert len(number) == 12 and number.isdigit() and number.startswith(FAKE_PROVINCE)
    assert len(full_name("P-VISIT-1").split()) == 3


def test_identity_spreads_over_many_patients():
    ids = {national_id(f"P{i:08d}") for i in range(10_000)}
    names = {full_name(f"P{i:08d}") for i in range(10_000)}
    assert len(ids) == 10_000
    assert len(names) > 5_000


def test_identity_rejects_empty_id():
    import pytest
    with pytest.raises(ValueError):
        full_name(" ")
