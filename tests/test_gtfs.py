"""Conversion des horaires GTFS, qui dépassent 24 h pour les courses d'après minuit."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "gtfs"))
from charger_gtfs import secondes  # noqa: E402


def test_secondes():
    assert secondes("00:00:00") == "0"
    assert secondes("05:30:15") == "19815"
    assert secondes("25:10:00") == "90600"
    assert secondes("") == ""


if __name__ == "__main__":
    test_secondes()
    print("ok")
