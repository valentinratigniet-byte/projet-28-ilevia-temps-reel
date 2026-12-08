"""Le producteur sait lire un flux GTFS-RT réel enregistré le 07/12/2026 vers 20 h."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "producteur"))
from producteur import lire  # noqa: E402


def test_lecture_flux_enregistre():
    horodatage, courses, arrets = lire((Path(__file__).parent / "donnees" / "exemple_2026-12-07.pb").read_bytes())
    assert horodatage > 1_700_000_000
    assert courses > 0 and arrets >= courses


if __name__ == "__main__":
    test_lecture_flux_enregistre()
    print("ok")
