"""Landing of the source hospital records: real values as published, without personal columns."""
import pyarrow.parquet as pq

from generators.real_admissions import land
from tests.unit.test_real_admissions import dbc_file

PERSONAL = {"NASC", "CEP", "N_AIH", "CPF_AUT", "GESTOR_CPF", "INSC_PN", "NUM_PROC", "SEQ_AIH5", "CGC_HOSP",
            "CNPJ_MANT", "MUNIC_RES", "RACA_COR", "ETNIA"}


def test_personal_columns_are_never_requested():
    assert not PERSONAL & set(land.COLUMNS)


def test_rows_keep_the_published_text_and_where_they_came_from(tmp_path, monkeypatch):
    fields = [("NASC", 8), *((name, 8) for name in land.COLUMNS)]
    published = [{name: "" for name in land.COLUMNS} | dict(CNES="2077485", DT_INTER="20260301", DIAG_PRINC="J189",
                                                            MORTE="0", VAL_TOT="1234.50", NASC="19500101"),
                 {name: "" for name in land.COLUMNS} | dict(CNES="2077485", DT_INTER="99999999", NASC="19600101")]
    monkeypatch.setattr(land, "fetch", lambda state, month: dbc_file(published, fields))
    target = tmp_path / "x.parquet"
    assert land.write_month("SP", "2026-03", str(target), batch=1) == 2
    rows = pq.read_table(target).to_pylist()
    assert "NASC" not in rows[0]
    assert (rows[0]["DIAG_PRINC"], rows[0]["VAL_TOT"], rows[0]["DT_INTER"]) == ("J189", "1234.50", "20260301")
    assert rows[1]["DT_INTER"] == "99999999"        # a wrong date is a matter for Silver, not for the landing
    assert [(r["_source_file"], r["_source_row"]) for r in rows] == [("RDSP2603.dbc", 1), ("RDSP2603.dbc", 2)]


def test_names_come_from_the_official_tables():
    import io
    import struct
    import zipfile

    def dbf(columns, rows):
        width = 1 + sum(size for _, size in columns)
        head = struct.pack("<4sIHH20x", b"\x03\x19\x01\x01", len(rows), 33 + 32 * len(columns), width)
        for name, size in columns:
            head += name.encode().ljust(11, b"\0") + b"C" + bytes(4) + bytes([size]) + bytes(15)
        return head + b"\r" + b"".join(b" " + "".join(v.ljust(s) for v, (_, s) in zip(row, columns)).encode("latin-1")
                                       for row in rows)

    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("DBF/TCNESSP.dbf", dbf([("CNES", 7), ("NOMEFANT", 20)], [("2077485", "HOSPITAL SÃO PAULO")]))
        archive.writestr("DBF/TB_SIGTAW.dbf", dbf([("IP_COD", 10), ("IP_DSCR", 20)], [("0303140151", "PNEUMONIA")]))
        archive.writestr("DBF/S_CID.DBF", dbf([("CD_COD", 4), ("CD_DESCR", 30)], [("J189", "J18.9 Pneumonia NE"),
                                                                                ("A00", "A00   Colera")]))
    assert list(land.names(buffer.getvalue(), "SP")) == [
        ("hospital", "2077485", "HOSPITAL SÃO PAULO"), ("procedure", "0303140151", "PNEUMONIA"),
        ("diagnosis", "J189", "Pneumonia NE"), ("diagnosis", "A00", "Colera")]
