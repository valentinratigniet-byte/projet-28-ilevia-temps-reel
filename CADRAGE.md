# Projet 28 — Ilévia en temps réel (Kafka, TimescaleDB, Grafana)

Cadrage du 04/12/2026.

## La question

**Quelles lignes du réseau Ilévia prennent du retard, à quelle heure et à quel arrêt ?**
On mesure en continu l'écart entre l'horaire prévu et l'horaire annoncé, puis on l'affiche en direct.

## Étape 0 : ce que les données permettent vraiment (vérifié le 04/12 à 22 h)

| Point | Constat |
|---|---|
| Flux temps réel | GTFS-RT : `https://proxy.transport.data.gouv.fr/resource/ilevia-lille-gtfs-rt`. Pas de clé, Licence Ouverte 2.0, disponible à 99,8 % |
| Contenu | **Uniquement des `trip_updates`** : ni `vehicle_positions`, ni `service_alerts` |
| Conséquence | **Pas de carte des bus.** Le projet porte sur les **retards**, pas sur les positions. Le pitch de la feuille de route est corrigé |
| Retards | Le champ `delay` n'est jamais rempli. Le flux donne seulement des heures de départ prévues. Le retard se **calcule** par jointure avec le GTFS théorique, sur `trip_id` + `stop_sequence` |
| Jointure testée | 113 courses sur 113 retrouvées et 1 500 arrêts sur 1 500 appariés. Retard médian +27 s, 90e centile +4 min 47 s, valeurs extrêmes −3 min 29 s et +1 h 55 (aberration probable, à filtrer) |
| Qualité annoncée | Le validateur MobilityData relève 66 erreurs « heures non croissantes » et 9 erreurs « trip_id absent du GTFS » : ce seront des tests de qualité dans le projet |
| GTFS théorique | `https://media.ilevia.fr/opendata/gtfs.zip`, 9,9 Mo, mis à jour **chaque jour** : il faut le recharger chaque nuit |
| Volume | 36 Ko par appel à 22 h (113 courses). Le volume aux heures de pointe sera mesuré pendant la première journée de collecte |
| Autre flux | SIRI SM (`ilevia-lille-siri-sm`), en réserve si le GTFS-RT s'arrête |

## Architecture

```
GTFS-RT (30 s) ──► producteur Python ──► Redpanda (topic ilevia.trip_updates, rétention 48 h)
                                              │
GTFS théorique (chaque nuit) ──► Postgres     ▼
                                   └──► consommateur Python : jointure → retard par arrêt
                                              │
                                              ▼
                              TimescaleDB : hypertable passages + agrégats continus (ligne × heure)
                                              │
                         Grafana (tableau public) ◄── Prometheus (décalage, messages/min, fraîcheur)
```

- **Producteur** : un appel toutes les 30 s. Il ne republie que si l'horodatage du flux a changé.
- **Consommateur** : garde la dernière prévision de chaque arrêt. Quand un arrêt disparaît du flux, le bus est passé : la ligne est écrite comme **passage constaté**. On n'écrit pas 1 500 lignes toutes les 30 s.
- **Rejeu** : relire 1 h de messages depuis Kafka (offset remis en arrière) reconstruit exactement les mêmes passages. C'est la démonstration du « journal ».
- **Alertes** : flux muet plus de 5 min, ou décalage du consommateur trop grand. Une ligne est aussi ajoutée sur la page de statut.

## Budget : règle de la moitié du gratuit

| Ressource | Limite (X) | Plafond (0,5X), tous projets confondus | Déjà pris par les autres projets | Projet 28 | Comment c'est tenu |
|---|---|---|---|---|---|
| Mémoire du VPS | 3,1 Go encore libres | 1,5 Go | — | **≤ 1,1 Go** : Redpanda 512 Mo, Timescale 320 Mo, Grafana 128 Mo, Prometheus 96 Mo, scripts 2 × 48 Mo | `mem_limit` sur chaque conteneur |
| Disque du VPS | 81 Go libres | 40 Go | 16 Go utilisés | **≤ 5 Go** | Rétention Kafka 48 h, rétention Timescale 90 jours sur le détail (agrégats gardés), Prometheus 7 jours |
| Proxy transport.data.gouv.fr | Aucun quota publié | — | 0 | 2 880 appels par jour (1 toutes les 30 s) | Le producteur ralentit à 60 s si le flux n'a pas changé ; arrêt automatique sur une erreur 429 |
| Cloud | — | — | — | **0** | Tout tourne sur le VPS |

Coût : **0 €**.

## Étapes

1. **Collecte brute** : Redpanda et producteur sur le VPS, 24 h de messages. On mesure le volume réel aux heures de pointe.
2. **GTFS théorique** : chargement chaque nuit dans Postgres et tests (trip_id inconnus, heures non croissantes).
3. **Consommateur et TimescaleDB** : passages constatés, agrégats continus, filtre des aberrations, test de rejeu.
4. **Grafana et Prometheus** : tableau public (retard par ligne, carte des arrêts colorée par retard moyen, heures noires) et métriques du pipeline.
5. **Vitrine** : README, schéma Archify, CI (test du parseur sur un fichier `.pb` enregistré, jointure sur un petit GTFS), publication.

Durée prévue : 1,5 semaine.

## Hors périmètre

- Positions des véhicules : absentes du flux.
- Prévision des retards : c'est le rôle du projet 29.
- Kafka Connect et Schema Registry : inutiles pour un seul flux et un seul consommateur.
