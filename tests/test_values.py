import pytest

from worker.values import check_value


@pytest.mark.parametrize(
    ("value", "kind", "expected"),
    [
        (None, "number", None),
        ("  Acme  ", "text", "Acme"),
        ("   ", "text", None),
        (12.5, "number", 12.5),
        (0, "number", 0),
        (False, "boolean", False),
        ("2026-03-04", "date", "2026-03-04"),
    ],
)
def test_good_values(value, kind, expected):
    assert check_value(value, kind) == expected


@pytest.mark.parametrize(
    ("value", "kind"),
    [
        (5, "text"),
        ("12.50", "number"),
        (True, "number"),
        (float("nan"), "number"),
        ("yes", "boolean"),
        (1, "boolean"),
        ("04/03/2026", "date"),
        ("2026-02-30", "date"),
        ("2026-03-04T10:00:00", "date"),
    ],
)
def test_wrong_types_are_refused(value, kind):
    with pytest.raises(ValueError):
        check_value(value, kind)
