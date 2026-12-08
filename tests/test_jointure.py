"""Jointure temps réel × GTFS théorique, dans un vrai TimescaleDB (variable BASE ; la CI en lance un).

Un petit GTFS fictif : une course de jour, une course d'après minuit (horaire GTFS 25:00:00).
On vérifie le retard calculé, la date de service retrouvée, l'idempotence et le rejet des courses inconnues.
"""
import calendar
import os
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parents[1] / "consommateur"))
from consommateur import INSERER, creer_schema, parametres  # noqa: E402

RACINE = Path(__file__).parents[1]
psycopg = pytest.importorskip("psycopg")
pytestmark = pytest.mark.skipif("BASE" not in os.environ, reason="pas de base TimescaleDB (variable BASE)")


def epoch(texte):  # heure de Paris en hiver (UTC+1), sans dépendre du fuseau de la machine
    return calendar.timegm(time.strptime(texte, "%Y-%m-%d %H:%M:%S")) - 3600


@pytest.fixture()
def conn():
    with psycopg.connect(os.environ["BASE"], autocommit=True) as c:
        c.execute("drop schema if exists rt cascade")
        c.execute("drop schema if exists gtfs cascade")
        c.execute((RACINE / "gtfs" / "schema.sql").read_text(encoding="utf-8"))
        c.execute("insert into gtfs.routes values ('L1', 'L1', 'Liane 1', 3, '27348B')")
        c.execute("insert into gtfs.trips values ('jour', 'L1', 's', 'CHU', 0), ('nuit', 'L1', 's', 'CHU', 0)")
        c.execute("""insert into gtfs.stop_times values
            ('jour', 1, 'A', '08:00:00', '08:00:00', 28800, 28800),
            ('jour', 2, 'B', '08:05:00', '08:05:00', 29100, 29100),
            ('nuit', 1, 'A', '25:00:00', '25:00:00', 90000, 90000)""")
        creer_schema(c)
        yield c


def test_retard_date_de_service_et_idempotence(conn):
    passages = [
        ("jour", 1, "A", epoch("2026-12-08 08:01:30")),  # +90 s
        ("jour", 2, "B", epoch("2026-12-08 08:04:00")),  # 60 s d'avance
        ("nuit", 1, "A", epoch("2026-12-09 01:02:00")),  # course du 08/12 à « 25:00 » : +120 s
        ("inconnue", 1, "A", epoch("2026-12-08 08:00:00")),  # absente du GTFS : non écrite
    ]
    assert conn.execute(INSERER, parametres(passages)).rowcount == 3
    conn.execute(INSERER, parametres(passages))  # rejeu : mêmes lignes, rien de plus
    lignes = conn.execute("select trip_id, stop_sequence, date_service::text, retard_s, aberrant, route_id "
                          "from rt.passages order by trip_id, stop_sequence").fetchall()
    assert lignes == [("jour", 1, "2026-12-08", 90, False, "L1"),
                      ("jour", 2, "2026-12-08", -60, False, "L1"),
                      ("nuit", 1, "2026-12-08", 120, False, "L1")]


def test_aberration_gardee_mais_hors_agregats(conn):
    conn.execute(INSERER, parametres([("jour", 1, "A", epoch("2026-12-08 09:00:00"))]))  # +1 h
    assert conn.execute("select aberrant from rt.passages").fetchone() == (True,)
    conn.execute("call refresh_continuous_aggregate('rt.retard_ligne_heure', null, null)")
    assert conn.execute("select count(*) from rt.retard_ligne_heure").fetchone() == (0,)
