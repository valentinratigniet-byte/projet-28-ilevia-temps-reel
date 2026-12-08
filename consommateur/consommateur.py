"""Consommateur : transforme les instantanés GTFS-RT en passages constatés, avec leur retard.

Chaque message est l'état complet du réseau. On garde la dernière heure annoncée de chaque arrêt ;
quand un arrêt sort du flux, le bus est passé : c'est un passage constaté, écrit une seule fois.
Au démarrage, on relit les dernières heures du topic : les écritures sont idempotentes, donc relire
reconstruit exactement les mêmes passages. `--verifier 1` le prouve sur la dernière heure.
"""
import argparse
import json
import os
import time
from pathlib import Path

from google.transit import gtfs_realtime_pb2

TOPIC = os.environ.get("TOPIC", "ilevia.trip_updates")
GROUPE = "passages"
SCHEMA = Path(__file__).with_name("passages.sql")
MARGE = 120  # un arrêt qui sort du flux annoncé à plus de 2 min n'est pas passé : course retirée (« perdu »)
SKIPPED = gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SKIPPED


def instantane(contenu: bytes):
    """Horodatage du flux, {(trip_id, stop_sequence): (stop_id, heure annoncée)}, courses aux heures non croissantes."""
    flux = gtfs_realtime_pb2.FeedMessage()
    flux.ParseFromString(contenu)
    arrets, non_croissantes = {}, 0
    for e in flux.entity:
        if not e.HasField("trip_update"):
            continue
        tu = e.trip_update
        heures = []
        for s in tu.stop_time_update:
            if s.schedule_relationship == SKIPPED or not s.departure.time:  # arrêt non desservi : pas de passage
                continue
            arrets[(tu.trip.trip_id, s.stop_sequence)] = (s.stop_id, s.departure.time)
            heures.append(s.departure.time)
        non_croissantes += heures != sorted(heures)
    return flux.header.timestamp, arrets, non_croissantes


def avancer(etat: dict, flux_ts: int, arrets: dict):
    """Arrêts sortis du flux depuis l'instantané précédent : passés (triés) ou perdus (course retirée)."""
    passages, perdus = [], 0
    for cle, (stop_id, heure) in etat.items():
        if cle in arrets:
            continue
        if heure <= flux_ts + MARGE:
            passages.append((cle[0], cle[1], stop_id, heure))
        else:
            perdus += 1
    return sorted(passages), perdus


def rejouer(messages):
    """Passages produits par une suite de messages (bytes), à partir d'un état vide. Sert au rejeu et aux tests."""
    etat, tous = {}, []
    for contenu in messages:
        flux_ts, arrets, _ = instantane(contenu)
        passages, _ = avancer(etat, flux_ts, arrets)
        tous += passages
        etat = arrets
    return tous


# Retard = heure annoncée - heure théorique. Le flux ne donne pas la date de service : on prend, entre le jour
# de l'heure annoncée et la veille, celui dont l'horaire théorique est le plus proche (courses d'après minuit).
# Minuit GTFS = midi moins 12 h, heure de Paris (juste aussi les jours de changement d'heure).
INSERER = """
insert into rt.passages (heure_theorique, date_service, trip_id, stop_sequence, stop_id, route_id, heure_prevue,
                         retard_s, aberrant)
select th.h, th.d, p.trip_id, p.seq, p.stop_id, t.route_id, p.prevue,
       extract(epoch from p.prevue - th.h)::int,
       extract(epoch from p.prevue - th.h) not between %(min)s and %(max)s
from unnest(%(trip)s::text[], %(seq)s::int[], %(stop)s::text[], %(prevue)s::timestamptz[])
       as p(trip_id, seq, stop_id, prevue)
join gtfs.stop_times st on st.trip_id = p.trip_id and st.stop_sequence = p.seq
left join gtfs.trips t on t.trip_id = p.trip_id
cross join lateral (
  select v.d, ((v.d + time '12:00') at time zone 'Europe/Paris') - interval '12 hours'
              + st.depart_s * interval '1 second' as h
  from (values ((p.prevue at time zone 'Europe/Paris')::date),
               ((p.prevue at time zone 'Europe/Paris')::date - 1)) v(d)
  order by abs(extract(epoch from p.prevue - (((v.d + time '12:00') at time zone 'Europe/Paris')
                                               - interval '12 hours' + st.depart_s * interval '1 second')))
  limit 1) th
on conflict (trip_id, date_service, stop_sequence, heure_theorique)
do update set heure_prevue = excluded.heure_prevue, retard_s = excluded.retard_s, aberrant = excluded.aberrant
"""
RETARD_MIN, RETARD_MAX = -600, 2700  # hors de [-10 min, +45 min] : aberration probable, gardée mais exclue des agrégats


def parametres(passages):
    return {"trip": [p[0] for p in passages], "seq": [p[1] for p in passages], "stop": [p[2] for p in passages],
            "prevue": [time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(p[3])) for p in passages],
            "min": RETARD_MIN, "max": RETARD_MAX}


def creer_schema(conn):
    # une instruction à la fois : un agrégat continu ne se crée pas dans un bloc de transaction
    for instr in SCHEMA.read_text(encoding="utf-8").split(";\n"):
        if instr.strip() and not all(l.strip().startswith("--") or not l.strip() for l in instr.splitlines()):
            conn.execute(instr)


def consommateur(serveurs, depuis_s):
    from confluent_kafka import Consumer, TopicPartition, OFFSET_END
    c = Consumer({"bootstrap.servers": serveurs, "group.id": GROUPE, "enable.auto.commit": False})
    tp = c.offsets_for_times([TopicPartition(TOPIC, 0, int(depuis_s * 1000))], timeout=10)[0]
    if tp.offset < 0:
        tp.offset = OFFSET_END
    c.assign([tp])
    return c


def main():
    import psycopg
    ap = argparse.ArgumentParser()
    ap.add_argument("--rejeu-h", type=float, default=2, help="heures relues au démarrage")
    ap.add_argument("--verifier", type=float, metavar="H",
                    help="rejoue H heures en mémoire et compare aux passages en base, sans rien écrire")
    args = ap.parse_args()
    serveurs = os.environ.get("KAFKA", "redpanda:9092")

    with psycopg.connect(os.environ["BASE"], autocommit=True) as conn:
        if args.verifier:
            return verifier(conn, serveurs, args.verifier)
        creer_schema(conn)
        c = consommateur(serveurs, time.time() - args.rejeu_h * 3600)
        etat = {}
        while True:
            m = c.poll(30)
            if m is None:
                continue
            if m.error():
                print(json.dumps({"t": int(time.time()), "erreur": str(m.error())}), flush=True)
                continue
            flux_ts, arrets, non_croissantes = instantane(m.value())
            passages, perdus = avancer(etat, flux_ts, arrets)
            etat = arrets
            with conn.transaction():
                ecrits = conn.execute(INSERER, parametres(passages)).rowcount if passages else 0
                conn.execute("""insert into rt.qualite (flux, arrets, passages, non_apparies, perdus, non_croissantes)
                                values (to_timestamp(%s), %s, %s, %s, %s, %s) on conflict (flux) do update set
                                passages = excluded.passages, non_apparies = excluded.non_apparies""",
                             (flux_ts, len(arrets), ecrits, len(passages) - ecrits, perdus, non_croissantes))
            c.commit(message=m, asynchronous=True)  # sert seulement à --verifier : savoir jusqu'où la base est à jour
            print(json.dumps({"t": int(time.time()), "flux": flux_ts, "offset": m.offset(), "passages": ecrits,
                              "non_apparies": len(passages) - ecrits, "perdus": perdus}), flush=True)


def verifier(conn, serveurs, heures):
    """Rejeu : relit les H dernières heures depuis Redpanda, recalcule les passages, les compare à la base."""
    from confluent_kafka import TopicPartition
    c = consommateur(serveurs, time.time() - heures * 3600)
    fin = c.committed([TopicPartition(TOPIC, 0)], timeout=10)[0].offset  # où en est le consommateur en service
    messages = []
    while True:
        m = c.poll(10)
        if m is None or m.offset() >= fin:
            break
        if not m.error():
            messages.append(m.value())
    c.close()
    # un arrêt qui sort du flux puis y revient est réécrit : la base garde la dernière version, on compare à celle-là
    rejoues = {(trip, seq): heure for trip, seq, _, heure in rejouer(messages)}
    conn.execute("create temp table rejeu (trip_id text, seq int, prevue timestamptz)")
    with conn.cursor().copy("copy rejeu from stdin") as cp:
        for (trip, seq), heure in rejoues.items():
            cp.write_row((trip, seq, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(heure))))
    identiques, differents, absents = conn.execute("""
        select count(*) filter (where p.heure_prevue = r.prevue),
               count(*) filter (where p.heure_prevue <> r.prevue),
               count(*) filter (where p.trip_id is null and exists (
                   select 1 from gtfs.stop_times st where st.trip_id = r.trip_id and st.stop_sequence = r.seq))
        from rejeu r left join rt.passages p
          on p.trip_id = r.trip_id and p.stop_sequence = r.seq
         and p.heure_theorique between r.prevue - interval '12 hours' and r.prevue + interval '12 hours'""").fetchone()
    print(f"rejeu de {heures} h : {len(messages)} messages, {len(rejoues)} passages recalculés ; "
          f"{identiques} identiques en base, {differents} différents, {absents} absents")
    return 0 if differents == 0 and absents == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
