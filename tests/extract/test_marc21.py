import io

from lakehouse.extract.marc21 import (
    DataField,
    MarcRecord,
    encode_record,
    read_records,
    to_marcxml,
)
from tests.extract.mds_fixtures import record


def test_binary_round_trip_keeps_every_field():
    original = record(title="Ñandú, ¿qué? : ensayo /", subjects=("Gauchos", "Pampas (Argentina)"))

    parsed = list(read_records(io.BytesIO(encode_record(original) * 2)))

    assert len(parsed) == 2
    assert parsed[0].controlfields == original.controlfields
    assert parsed[0].datafields == original.datafields
    assert parsed[0].leader[5:12] == original.leader[5:12]


def test_lengths_count_bytes_not_characters():
    # Multi-byte UTF-8 before the next field would shift offsets counted in characters
    original = record(title="Perón, Juan Domingo — discursos")

    parsed = next(read_records(io.BytesIO(encode_record(original))))

    assert parsed.fields("245")[0].values("a") == ["Perón, Juan Domingo — discursos"]
    assert parsed.control("008") == original.control("008")


def test_marcxml_escapes_and_drops_invalid_characters():
    r = MarcRecord(
        leader="00000cam a2200000 a 4500",
        controlfields=[("001", "1")],
        datafields=[DataField("245", "0", "0", [("a", 'A & B <c> "d"\x07')])],
    )

    xml = to_marcxml([r]).decode()

    assert 'xmlns="http://www.loc.gov/MARC21/slim"' in xml
    assert "A &amp; B &lt;c&gt;" in xml
    assert "\x07" not in xml
