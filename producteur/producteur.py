"""Producteur : lit le flux GTFS-RT d'Ilévia et publie chaque nouvelle version, brute, dans Redpanda.

Le message garde le protobuf tel quel (le consommateur le décode) ; la clé est l'horodatage du flux.
Une ligne JSON par appel sur la sortie standard sert à mesurer le volume (étape 1 du cadrage).
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

from google.transit import gtfs_realtime_pb2

URL = "https://proxy.transport.data.gouv.fr/resource/ilevia-lille-gtfs-rt"
TOPIC = os.environ.get("TOPIC", "ilevia.trip_updates")
RETENTION_MS = 48 * 3600 * 1000
PAUSE, PAUSE_INCHANGE = 30, 60


def lire(contenu: bytes) -> tuple[int, int, int]:
    """Horodatage du flux, nombre de courses, nombre d'arrêts annoncés."""
    flux = gtfs_realtime_pb2.FeedMessage()
    flux.ParseFromString(contenu)
    courses = [e.trip_update for e in flux.entity if e.HasField("trip_update")]
    return flux.header.timestamp, len(courses), sum(len(c.stop_time_update) for c in courses)


def creer_topic(admin):
    from confluent_kafka.admin import NewTopic
    if TOPIC not in admin.list_topics(timeout=10).topics:
        admin.create_topics([NewTopic(TOPIC, 1, 1, config={"retention.ms": str(RETENTION_MS)})])[TOPIC].result()


def main():
    from confluent_kafka import Producer
    from confluent_kafka.admin import AdminClient

    serveurs = os.environ.get("KAFKA", "redpanda:9092")
    creer_topic(AdminClient({"bootstrap.servers": serveurs}))
    prod = Producer({"bootstrap.servers": serveurs, "compression.type": "zstd"})
    dernier = None
    while True:
        try:
            with urllib.request.urlopen(urllib.request.Request(URL, headers={"User-Agent": "projet-28-portfolio"}),
                                        timeout=20) as r:
                contenu = r.read()
        except urllib.error.HTTPError as e:
            print(json.dumps({"t": int(time.time()), "erreur": e.code}), flush=True)
            if e.code == 429:  # le proxy demande de ralentir : on s'arrête, on ne force pas
                sys.exit("429 reçu : arrêt du producteur")
            time.sleep(PAUSE_INCHANGE)
            continue
        except (urllib.error.URLError, TimeoutError) as e:
            print(json.dumps({"t": int(time.time()), "erreur": str(e)[:80]}), flush=True)
            time.sleep(PAUSE_INCHANGE)
            continue

        horodatage, courses, arrets = lire(contenu)
        nouveau = horodatage != dernier
        if nouveau:
            prod.produce(TOPIC, key=str(horodatage), value=contenu)
            prod.flush(10)
            dernier = horodatage
        print(json.dumps({"t": int(time.time()), "flux": horodatage, "octets": len(contenu),
                          "courses": courses, "arrets": arrets, "publie": nouveau}), flush=True)
        time.sleep(PAUSE if nouveau else PAUSE_INCHANGE)


if __name__ == "__main__":
    main()
