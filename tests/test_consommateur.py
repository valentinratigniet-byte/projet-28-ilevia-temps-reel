"""Le consommateur transforme des instantanés en passages, et le rejeu redonne les mêmes passages.

Les messages 2 et 3 sont fabriqués à partir du flux réel du 07/12/2026 : on retire des arrêts, comme le fait
le flux quand un bus passe, et une course entière annoncée loin dans le futur (course retirée).
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "consommateur"))
from consommateur import avancer, instantane, rejouer  # noqa: E402
from google.transit import gtfs_realtime_pb2  # noqa: E402

BRUT = (Path(__file__).parent / "donnees" / "exemple_2026-12-07.pb").read_bytes()


def suivant(contenu: bytes, retirer_premiers: int, retirer_course: str | None = None) -> bytes:
    """Message d'après : chaque course perd ses premiers arrêts, l'horodatage avance jusqu'à la dernière heure retirée."""
    f = gtfs_realtime_pb2.FeedMessage()
    f.ParseFromString(contenu)
    fin = f.header.timestamp
    for e in list(f.entity):
        if e.trip_update.trip.trip_id == retirer_course:
            f.entity.remove(e)
            continue
        arrets = e.trip_update.stop_time_update
        for s in list(arrets)[:retirer_premiers]:
            fin = max(fin, s.departure.time)
            arrets.remove(s)
    f.header.timestamp = fin
    return f.SerializeToString()


def test_instantane_ignore_les_arrets_non_desservis():
    ts, arrets, non_croissantes = instantane(BRUT)
    assert ts == 1796674928
    assert len(arrets) == 2136 - 17  # 17 arrêts SKIPPED dans ce flux
    assert non_croissantes >= 0


def test_arrets_sortis_du_flux_deviennent_des_passages():
    _, etat, _ = instantane(BRUT)
    course_future = max(etat, key=lambda k: etat[k][1])[0]  # course dont un arrêt est annoncé le plus tard
    m2 = suivant(BRUT, 1, retirer_course=course_future)
    ts2, arrets2, _ = instantane(m2)
    passages, perdus = avancer(etat, ts2, arrets2)
    assert passages and all(h <= ts2 + 120 for *_, h in passages)
    assert perdus > 0  # les arrêts futurs de la course retirée ne sont pas des passages
    assert {(p[0], p[1]) for p in passages}.isdisjoint(arrets2)


def test_rejeu_redonne_les_memes_passages():
    m2 = suivant(BRUT, 2)
    m3 = suivant(m2, 3)
    complet = rejouer([BRUT, m2, m3])
    depuis_m2 = rejouer([m2, m3])  # le rejeu commence plus tard, avec un état vide
    _, etat2, _ = instantane(m2)
    passages_m3 = [p for p in complet if (p[0], p[1]) in etat2]
    assert depuis_m2 == passages_m3 and depuis_m2


if __name__ == "__main__":
    for t in (test_instantane_ignore_les_arrets_non_desservis, test_arrets_sortis_du_flux_deviennent_des_passages,
              test_rejeu_redonne_les_memes_passages):
        t()
    print("ok")
