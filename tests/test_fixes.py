"""Regression tests for: default format version, 'Erzeugt am' timestamp,
Windows-1252 encoding (euro sign), atomic save, numeric types and the
official DATEV column headings."""

import datetime
import decimal
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import pydatev  # noqa: E402


def make_bs(**kwargs):
    return pydatev.Buchungsstapel(
        berater=1001,
        mandant=1,
        wirtschaftsjahr_beginn=datetime.date(2026, 1, 1),
        sachkontennummernlänge=4,
        datum_von=datetime.date(2026, 1, 1),
        datum_bis=datetime.date(2026, 12, 31),
        **kwargs,
    )


def header_fields(path):
    with open(path, "rb") as f:
        return f.read().decode("cp1252").splitlines()[0].split(";")


def test_default_format_version_is_13(tmp_path):
    bs = make_bs()
    bs.add_buchung(umsatz=1.0, soll_haben="S", konto="4930", gegenkonto="1200", belegdatum=datetime.date(2026, 5, 6))
    path = tmp_path / "EXTF_v.csv"
    bs.save(str(path))
    assert header_fields(path)[4] == "13"


def test_erzeugt_am_is_set_automatically_with_17_digits(tmp_path):
    bs = make_bs()
    bs.add_buchung(umsatz=1.0, soll_haben="S", konto="4930", gegenkonto="1200", belegdatum=datetime.date(2026, 5, 6))
    path = tmp_path / "EXTF_ts.csv"
    bs.save(str(path))
    value = header_fields(path)[5]
    assert len(value) == 17 and value.isdigit()


def test_erzeugt_am_accepts_datetime_now_and_round_trips_milliseconds(tmp_path):
    bs = make_bs()
    bs.metadata["Erzeugt am"] = datetime.datetime(2026, 12, 13, 14, 15, 16, 789654)
    bs.add_buchung(umsatz=1.0, soll_haben="S", konto="4930", gegenkonto="1200", belegdatum=datetime.date(2026, 5, 6))
    path = tmp_path / "EXTF_ms.csv"
    bs.save(str(path))
    assert header_fields(path)[5] == "20261213141516789"
    loaded = pydatev.Buchungsstapel(filename=str(path))
    assert loaded.metadata["Erzeugt am"] == datetime.datetime(2026, 12, 13, 14, 15, 16, 789000)


def test_euro_sign_and_umlauts_are_written_as_windows_1252(tmp_path):
    bs = make_bs()
    e = bs.add_buchung(umsatz=10.0, soll_haben="S", konto="4930", gegenkonto="1200", belegdatum=datetime.date(2026, 5, 6))
    e["Buchungstext"] = "Gebühr 10 € Müller"
    path = tmp_path / "EXTF_euro.csv"
    bs.save(str(path))
    raw = path.read_bytes()
    assert b"\x80" in raw  # euro sign in Windows-1252
    assert b"\xfc" in raw  # u-umlaut in Windows-1252
    loaded = pydatev.Buchungsstapel(filename=str(path))
    assert loaded.data[0]["Buchungstext"] == "Gebühr 10 € Müller"


def test_failed_save_leaves_no_file_behind(tmp_path):
    bs = make_bs()
    e = bs.add_buchung(umsatz=10.0, soll_haben="S", konto="4930", gegenkonto="1200", belegdatum=datetime.date(2026, 5, 6))
    e["Buchungstext"] = "Emoji 😀"  # not representable in Windows-1252
    path = tmp_path / "EXTF_fail.csv"
    with pytest.raises(pydatev.DatevFormatError):
        bs.save(str(path))
    assert list(tmp_path.iterdir()) == []


def test_failed_save_keeps_existing_file_intact(tmp_path):
    path = tmp_path / "EXTF_keep.csv"
    good = make_bs()
    good.add_buchung(umsatz=1.0, soll_haben="S", konto="4930", gegenkonto="1200", belegdatum=datetime.date(2026, 5, 6))
    good.save(str(path))
    before = path.read_bytes()
    bad = make_bs()
    e = bad.add_buchung(umsatz=1.0, soll_haben="S", konto="4930", gegenkonto="1200", belegdatum=datetime.date(2026, 5, 6))
    e["Buchungstext"] = "😀"
    with pytest.raises(pydatev.DatevFormatError):
        bad.save(str(path))
    assert path.read_bytes() == before


@pytest.mark.parametrize("umsatz, expected", [(10, "10,00"), (49.9, "49,90"), (decimal.Decimal("1234.5"), "1234,50")])
def test_umsatz_accepts_int_float_and_decimal(tmp_path, umsatz, expected):
    bs = make_bs()
    bs.add_buchung(umsatz=umsatz, soll_haben="S", konto="4930", gegenkonto="1200", belegdatum=datetime.date(2026, 5, 6))
    path = tmp_path / "EXTF_num.csv"
    bs.save(str(path))
    row = path.read_bytes().decode("cp1252").splitlines()[2].split(";")
    assert row[0] == expected


def test_umsatz_rejects_bool():
    bs = make_bs()
    with pytest.raises(pydatev.DatevFormatError):
        bs.add_buchung(umsatz=True)


def test_column_headings_and_aliases():
    bs = make_bs()
    # Test default heading labels
    entry = bs.add_buchung(umsatz=34.56, soll_haben="S", konto="3333", gegenkonto="1111", belegdatum=datetime.date(2021, 2, 1))
    header = bs.serialize_data().splitlines()[0]
    assert ";Konto;" in header and ";Kontonummer;" not in header
    assert ";KOST1 - Kostenstelle;" in header and ";Kost 1 - Kostenstelle;" not in header
    assert ";Buchungstyp;" in header and ";Buchungstyp (Anzahlungen);" not in header

    # Test heading labels after using original label names.
    entry["Kontonummer"] = "3333"
    entry["Kost 1 - Kostenstelle"] = "kostenstelle"
    entry["Buchungstyp (Anzahlungen)"] = "AN"
    header = bs.serialize_data().splitlines()[0]
    assert ";Konto;" not in header and "Kontonummer;" in header
    assert ";KOST1 - Kostenstelle;" not in header and "Kost 1 - Kostenstelle;" in header
    assert ";Buchungstyp;" not in header and "Buchungstyp (Anzahlungen);" in header
