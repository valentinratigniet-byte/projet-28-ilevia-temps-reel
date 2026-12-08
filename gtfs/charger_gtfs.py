"""Étape 2 : charge le GTFS théorique d'Ilévia dans la base, une fois par nuit, puis le contrôle.

Tout se fait dans une seule transaction : si un fichier est faux, la base garde le GTFS de la veille.
Si le fichier n'a pas changé depuis le dernier chargement (même ETag), on ne fait rien.
"""
import csv
import io
import os
import sys
import time
import urllib.request
import zipfile
from pathlib import Path

import psycopg

URL = "https://media.ilevia.fr/opendata/gtfs.zip"
SCHEMA = Path(__file__).with_name("schema.sql")
CONTROLES = Path(__file__).with_name("controles.sql")

# fichier GTFS -> colonnes gardées (dans l'ordre de la table)
TABLES = {
    "routes": ["route_id", "route_short_name", "route_long_name", "route_type", "route_color"],
    "stops": ["stop_id", "stop_name", "stop_lat", "stop_lon", "location_type", "parent_station"],
    "trips": ["trip_id", "route_id", "service_id", "trip_headsign", "direction_id"],
    "calendar_dates": ["service_id", "date", "exception_type"],
    "stop_times": ["trip_id", "stop_sequence", "stop_id", "arrival_time", "departure_time"],
}


def secondes(h: str) -> str:
    """'25:10:00' -> '90600' : les horaires GTFS dépassent 24 h pour les courses d'après minuit."""
    if not h:
        return ""
    hh, mm, ss = h.split(":")
    return str(int(hh) * 3600 + int(mm) * 60 + int(ss))


def lignes(z: zipfile.ZipFile, nom: str):
    with z.open(f"{nom}.txt") as f:
        for r in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            vals = [r.get(c, "") for c in TABLES[nom]]
            if nom == "stop_times":
                vals += [secondes(r["arrival_time"]), secondes(r["departure_time"])]
            yield [v if v != "" else None for v in vals]


def telecharger(etag_connu):
    req = urllib.request.Request(URL, headers={"User-Agent": "projet-28-portfolio"})
    with urllib.request.urlopen(req, timeout=120) as r:
        etag = r.headers.get("ETag")
        if etag and etag == etag_connu:
            return etag, None
        return etag, r.read()


def charger(conn, contenu: bytes, etag: str | None) -> dict:
    z = zipfile.ZipFile(io.BytesIO(contenu))
    comptes = {}
    with conn.transaction():
        conn.execute(SCHEMA.read_text(encoding="utf-8"))
        conn.execute("truncate " + ", ".join(f"gtfs.{t}" for t in TABLES))
        for nom in TABLES:  # ordre : les tables référencées d'abord
            cols = TABLES[nom] + (["arrivee_s", "depart_s"] if nom == "stop_times" else [])
            with conn.cursor().copy(f"copy gtfs.{nom} ({', '.join(cols)}) from stdin") as cp:
                n = 0
                for v in lignes(z, nom):
                    cp.write_row(v)
                    n += 1
            comptes[nom] = n
        conn.execute("analyze gtfs.stop_times")
        conn.execute("insert into gtfs.chargements (etag, octets, stop_times) values (%s, %s, %s)",
                     (etag, len(contenu), comptes["stop_times"]))
        conn.execute(CONTROLES.read_text(encoding="utf-8"))
    return comptes


def main():
    debut = time.time()
    with psycopg.connect(os.environ["BASE"], autocommit=True) as conn:
        conn.execute(SCHEMA.read_text(encoding="utf-8"))
        row = conn.execute("select etag from gtfs.chargements order by charge_le desc limit 1").fetchone()
        etag, contenu = telecharger(row[0] if row else None)
        if contenu is None:
            print(f"GTFS inchangé (ETag {etag}), rien à faire")
            return
        comptes = charger(conn, contenu, etag)
        print("chargé en", round(time.time() - debut), "s :", comptes)
        for c, nb, ex in conn.execute("select controle, nb, exemple from gtfs.controles "
                                      "where charge_le = (select max(charge_le) from gtfs.controles) order by controle"):
            print(f"  {c:32} {nb:>6}  {ex or ''}")


if __name__ == "__main__":
    sys.exit(main())
