import pytest

from custom_components.hass_databricks.schedule import parse_times


def test_parse_times_sorts_and_dedupes():
    assert parse_times("15:30, 03:00,03:00") == [(3, 0), (15, 30)]


@pytest.mark.parametrize("bad", ["", " , ", "3", "24:00", "12:60", "ab:cd", "12:3x"])
def test_parse_times_rejects_bad_input(bad):
    with pytest.raises(ValueError):
        parse_times(bad)
