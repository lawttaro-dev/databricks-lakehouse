"""Binary MARC 21 (ISO 2709) in, MARCXML out: the formats of the MDSConnect bulk files.

ISO 2709 in one paragraph: a record is a 24-byte leader, a directory of 12-byte entries
(3-byte tag, 4-byte field length, 5-byte offset) ended by a field terminator (0x1E), then the
fields. Lengths and offsets count bytes, so the record is sliced as bytes and each field is
decoded on its own. Control fields (001-009) are plain values; data fields have two indicator
characters, then subfields, each introduced by 0x1F and a one-character code. 0x1D ends the
record. The leader's first five characters are the record length.

No pymarc: the format is small, and the extractor keeps its dependencies minimal.
"""

import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from typing import BinaryIO
from xml.sax.saxutils import escape, quoteattr

FIELD_TERMINATOR = b"\x1e"
RECORD_TERMINATOR = b"\x1d"
SUBFIELD_DELIMITER = "\x1f"
MARCXML_NS = "http://www.loc.gov/MARC21/slim"

# XML 1.0 forbids most control characters; a few catalog records carry them
_INVALID_XML = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f￾￿]")


@dataclass
class DataField:
    tag: str
    ind1: str
    ind2: str
    subfields: list[tuple[str, str]]

    def values(self, *codes: str) -> list[str]:
        return [value for code, value in self.subfields if code in codes]


@dataclass
class MarcRecord:
    leader: str
    controlfields: list[tuple[str, str]] = field(default_factory=list)
    datafields: list[DataField] = field(default_factory=list)

    def control(self, tag: str) -> str | None:
        return next((value for t, value in self.controlfields if t == tag), None)

    def fields(self, *tags: str) -> list[DataField]:
        return [f for f in self.datafields if f.tag in tags]


def read_records(stream: BinaryIO) -> Iterator[MarcRecord]:
    """Records from a binary MARC stream (e.g. `gzip.open(path, "rb")`)."""
    while head := stream.read(5):
        if not head.strip():
            return
        length = int(head)
        yield parse_record(head + stream.read(length - 5))


def parse_record(data: bytes) -> MarcRecord:
    base = int(data[12:17])
    record = MarcRecord(leader=data[:24].decode("utf-8", "replace"))
    directory = data[24 : base - 1]
    for i in range(0, len(directory), 12):
        tag = directory[i : i + 3].decode()
        length = int(directory[i + 3 : i + 7])
        start = int(directory[i + 7 : i + 12])
        raw = data[base + start : base + start + length - 1].decode("utf-8", "replace")
        if tag < "010":
            record.controlfields.append((tag, raw))
        else:
            ind1, ind2 = (raw[:2] + "  ")[:2]
            subfields = [(s[0], s[1:]) for s in raw[2:].split(SUBFIELD_DELIMITER) if s]
            record.datafields.append(DataField(tag, ind1, ind2, subfields))
    return record


def encode_record(record: MarcRecord) -> bytes:
    """The reverse of `parse_record`: used by tests to build binary fixtures."""
    bodies: list[tuple[str, bytes]] = [
        (tag, value.encode() + FIELD_TERMINATOR) for tag, value in record.controlfields
    ]
    for f in record.datafields:
        subs = "".join(SUBFIELD_DELIMITER + code + value for code, value in f.subfields)
        bodies.append((f.tag, (f.ind1 + f.ind2 + subs).encode() + FIELD_TERMINATOR))
    directory, offset = b"", 0
    for tag, body in bodies:
        directory += f"{tag}{len(body):04d}{offset:05d}".encode()
        offset += len(body)
    base = 24 + len(directory) + 1
    data = directory + FIELD_TERMINATOR + b"".join(b for _, b in bodies) + RECORD_TERMINATOR
    leader = f"{24 + len(data):05d}" + record.leader[5:12] + f"{base:05d}" + record.leader[17:24]
    return leader.encode() + data


def _text(value: str) -> str:
    return escape(_INVALID_XML.sub("", value))


def _attr(value: str) -> str:
    return quoteattr(_INVALID_XML.sub("", value))


def to_marcxml(records: Iterable[MarcRecord]) -> bytes:
    """A MARCXML `<collection>`: each `<record>` is one row for the bronze reader."""
    out = [f'<?xml version="1.0" encoding="UTF-8"?>\n<collection xmlns="{MARCXML_NS}">']
    for r in records:
        out.append(f"<record><leader>{_text(r.leader)}</leader>")
        for tag, value in r.controlfields:
            out.append(f"<controlfield tag={_attr(tag)}>{_text(value)}</controlfield>")
        for f in r.datafields:
            out.append(f"<datafield tag={_attr(f.tag)} ind1={_attr(f.ind1)} ind2={_attr(f.ind2)}>")
            out.extend(
                f"<subfield code={_attr(code)}>{_text(value)}</subfield>"
                for code, value in f.subfields
            )
            out.append("</datafield>")
        out.append("</record>")
    out.append("</collection>\n")
    return "\n".join(out).encode()
