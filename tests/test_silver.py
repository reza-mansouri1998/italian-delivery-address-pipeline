"""Focused tests of Silver validity, normalization and conflict rules."""

from datetime import date

import pytest

from delivery_pipeline.silver import prepare_pharmacies, select_valid_pharmacies

CUTOFF = date(2026, 12, 24)


def test_inclusive_validity_and_leading_zeros(spark):
    raw = spark.sql(
        """
        SELECT * FROM VALUES
            ('0001', '001276', '  Via  Roma, 13/b  ', '24/12/2026', '24/12/2026'),
            ('0002', '001276', 'Via Roma, 14', '01/12/2026', '-'),
            ('0003', '001276', 'Via Roma, 15', '01/12/2026', '23/12/2026'),
            ('0004', '001276', 'Via Roma, 16', '25/12/2026', '-')
        AS p(cod_farmacia, cod_comune, indirizzo, data_inizio_validita,
             data_fine_validita)
        """
    )

    selected = select_valid_pharmacies(raw, CUTOFF)
    rows = {row.pharmacy_id: row for row in prepare_pharmacies(selected).collect()}
    assert set(rows) == {"0001", "0002"}

    first = rows["0001"]
    assert first.municipality_code == "001276"
    assert first.source_address == "  Via  Roma, 13/b  "
    assert first.normalized_address == "VIA ROMA, 13/B"
    assert first.street_name == "VIA ROMA"
    assert first.civic_number == "13"
    assert first.suffix == "B"
    assert first.pre_match_status == "READY_FOR_MATCH"
    assert rows["0002"].suffix == ""


@pytest.mark.parametrize(
    ("valid_from", "valid_to"),
    [
        ("invalid", "-"),
        ("01/12/2026", "invalid"),
        ("01/12/2026", None),
    ],
)
def test_invalid_validity_dates_rejected(spark, valid_from, valid_to):
    end = "CAST(NULL AS STRING)" if valid_to is None else f"'{valid_to}'"
    raw = spark.sql(
        f"""
        SELECT '0001' AS cod_farmacia, '001276' AS cod_comune,
               'Via Roma, 13' AS indirizzo,
               '{valid_from}' AS data_inizio_validita,
               {end} AS data_fine_validita
        """
    )

    with pytest.raises(ValueError, match="invalid validity dates"):
        select_valid_pharmacies(raw, CUTOFF)


def test_conflicting_rows_do_not_select_an_arbitrary_address(spark):
    raw = spark.sql(
        """
        SELECT * FROM VALUES
            ('0001', '001276', 'Via Roma, 13', '01/12/2026', '-'),
            ('0001', '001276', 'Via Roma, 14', '01/12/2026', '-')
        AS p(cod_farmacia, cod_comune, indirizzo, data_inizio_validita,
             data_fine_validita)
        """
    )
    selected = select_valid_pharmacies(raw, CUTOFF)
    rows = prepare_pharmacies(selected).collect()
    assert len(rows) == 1
    row = rows[0]
    assert row.pharmacy_id == "0001"
    assert row.source_record_count == 2
    assert row.pre_match_status == "SOURCE_CONFLICT"
    assert row.municipality_code is None
    assert row.source_address is None
    assert row.street_name is None
    assert row.civic_number is None
    assert row.suffix is None
