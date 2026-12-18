"""MARC records shaped like the MDSConnect snapshot, for extractor and pipeline tests."""

from lakehouse.extract.marc21 import DataField, MarcRecord

LEADER = "00000cam a2200000 a 4500"


def record(
    lccn: str = "   50012535 ",
    modified: str = "20160101000000.0",
    title: str = "The voice of Peron (snapshot)",
    pub_country: str = "ag ",
    geo: tuple[str, ...] = ("s-ag---",),
    subjects: tuple[str, ...] = (),
) -> MarcRecord:
    f008 = f"780919s1950    {pub_country}c          000 0 eng  "
    fields = [DataField("010", " ", " ", [("a", lccn)])]
    if geo:
        fields.append(DataField("043", " ", " ", [("a", g) for g in geo]))
    fields.append(DataField("245", "1", "4", [("a", title)]))
    fields += [DataField("650", " ", "0", [("a", s)]) for s in subjects]
    return MarcRecord(
        leader=LEADER,
        controlfields=[("001", lccn), ("005", modified), ("008", f008)],
        datafields=fields,
    )


def unrelated() -> MarcRecord:
    """Published in the US, about Canada: filtered out."""
    return record(lccn="   99000001 ", pub_country="nyu", geo=("n-cn---",), subjects=("Canada",))
