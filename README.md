# Les retards du réseau Ilévia, mesurés en temps réel

[![CI](https://github.com/valentinratigniet-byte/projet-28-ilevia-temps-reel/actions/workflows/ci.yml/badge.svg)](https://github.com/valentinratigniet-byte/projet-28-ilevia-temps-reel/actions/workflows/ci.yml)
![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB) ![Redpanda](https://img.shields.io/badge/Redpanda%20(Kafka)-26.3-E2401B) ![TimescaleDB](https://img.shields.io/badge/TimescaleDB-2.32-FDB515) ![Grafana](https://img.shields.io/badge/Grafana-13.3-F46800) ![Prometheus](https://img.shields.io/badge/Prometheus-3.16-E6522C) ![Docker](https://img.shields.io/badge/Docker-VPS-2496ED) ![Licence MIT](https://img.shields.io/badge/licence-MIT-555)

**Tableau en ligne : [ilevia.76.13.43.130.sslip.io](https://ilevia.76.13.43.130.sslip.io)** (mis à jour chaque minute, sans compte) ·
données ouvertes Ilévia (GTFS-RT et GTFS, Licence Ouverte 2.0) · projet indépendant, sans lien avec Ilévia

Toutes les 30 secondes, Ilévia publie l'heure de départ annoncée de chaque bus, tram et métro encore en route
dans la métropole lilloise. Ce projet capte ce flux, le garde dans un journal Kafka, calcule le retard réel à chaque
arrêt en le comparant à l'horaire théorique, et l'affiche en direct. Il tourne en continu sur un petit serveur,
avec un budget mémoire fixé à l'avance et tenu.

## Question

**Quelles lignes du réseau prennent du retard, à quelle heure et à quel arrêt ?**

![Tableau Grafana : retard médian, lignes les plus en retard, heures noires, carte des arrêts](docs/tableau-grafana.png)

## Résultats

Premières heures de collecte, soirée du 08/12/2026 (6 137 passages constatés) :

| Mesure | Valeur |
|---|---|
| Retard médian au départ d'un arrêt | **+52 s** |
| 10 % des passages les plus en avance / en retard | −47 s / **+4 min 04** |
| Passages à plus de 3 min de retard | **16,4 %** |
| Lignes les plus en retard (moyenne, au moins 20 passages) | CO3 (+9,2 min), 58 (+5,0 min), 14 (+3,2 min) |
| Passages du flux retrouvés dans les horaires théoriques | **100 %** (0 non apparié) |
| Retards aberrants (hors −10 min / +45 min), gardés mais exclus des moyennes | 3 sur 6 137 |
| Rejeu d'une heure de messages depuis Redpanda | **1 923 passages recalculés, 1 923 identiques** en base |

Ces chiffres couvrent une seule soirée : le tableau en ligne donne les valeurs à jour, sur la période choisie.

Volume du flux, mesuré sur 26 h avant de dimensionner quoi que ce soit :

| | Creux (2 h) | Soirée (22 h) | Pointe (7 h et 17 h) |
|---|---|---|---|
| Courses en circulation | 0 | 113 | **586** |
| Arrêts annoncés | 0 | 1 532 | **5 473** |
| Taille d'un message | 0 Ko | 36 Ko | **135 Ko** |

Soit 210 Mo bruts par jour, ramenés à **69 Mo sur disque** par la compression zstd de Redpanda. Une seule erreur du
serveur source (502) en 26 h.

## Ce que le flux permet vraiment

Vérifié avant de coder (détail dans [CADRAGE.md](CADRAGE.md)) :

- Le flux GTFS-RT d'Ilévia ne contient **que des prévisions de passage** (`trip_updates`) : ni position des
  véhicules, ni alertes. Le projet porte donc sur les retards, pas sur une carte des bus.
- Le champ `delay` n'est **jamais rempli**, et la date de service des courses (`start_date`) est absente. Le retard
  doit être calculé, en joignant le GTFS théorique (`gtfs.zip`, republié chaque jour) sur `trip_id` + `stop_sequence`.
- Le flux retire un arrêt dès que le bus l'a quitté : c'est ce qui permet de dater un **passage constaté**.

## Architecture

![Schéma d'architecture](docs/architecture.png)

**[Ouvrir le schéma interactif](https://htmlpreview.github.io/?https://github.com/valentinratigniet-byte/projet-28-ilevia-temps-reel/blob/main/docs/architecture.html)**
(zoom, recherche, suivi des flux, export PNG/SVG). Généré avec [Archify](https://github.com/tt-a1i/archify) depuis
[`docs/architecture.archify.json`](docs/architecture.archify.json).

| Brique | Rôle | Fichiers |
|---|---|---|
| Producteur | Interroge le flux toutes les 30 s, publie le protobuf **brut** dans Redpanda seulement s'il a changé, s'arrête de lui-même sur une erreur 429 | [`producteur/`](producteur/producteur.py) |
| Redpanda | Journal Kafka : topic `ilevia.trip_updates`, une partition, rétention 48 h | [`docker-compose.yml`](docker-compose.yml) |
| Chargeur GTFS | Chaque nuit (cron), recharge le GTFS théorique en **une transaction** (la veille reste en place si le fichier est faux), sauté si l'ETag n'a pas changé, puis 5 contrôles de qualité | [`gtfs/`](gtfs/charger_gtfs.py) |
| Consommateur | Transforme chaque instantané en passages constatés, calcule le retard dans la base, compte les défauts du flux | [`consommateur/`](consommateur/consommateur.py) |
| TimescaleDB | Hypertable `rt.passages` (90 jours), agrégats continus ligne × heure et arrêt × jour, table `rt.qualite` (un constat par message) | [`consommateur/passages.sql`](consommateur/passages.sql) |
| Prometheus | Lit les métriques de Redpanda : messages reçus, décalage du consommateur ; 2 alertes | [`prometheus/`](prometheus/) |
| Grafana | Tableau public provisionné : visiteurs anonymes en lecture seule | [`grafana/`](grafana/) |

## Comment le retard est calculé

1. **Un instantané = l'état complet du réseau.** Le consommateur garde, pour chaque arrêt de chaque course, la dernière
   heure de départ annoncée.
2. **Un arrêt qui sort du flux = un bus passé.** Il devient un passage constaté, écrit une seule fois, avec sa dernière
   heure annoncée. On n'écrit donc pas 5 000 lignes toutes les 30 s, mais une par arrêt desservi.
3. **Sauf s'il sort trop tôt.** Un arrêt qui disparaît alors qu'il était annoncé plus de 2 min dans le futur n'a pas été
   desservi (course retirée du flux) : il est compté comme « perdu », pas comme un passage. Les arrêts marqués
   `SKIPPED` (non desservis) sont ignorés.
4. **Retard = heure annoncée − horaire théorique.** Le flux ne donnant pas la date de service, la base prend, entre le
   jour de l'heure annoncée et la veille, celui dont l'horaire théorique est le plus proche. C'est ce qui rattache au
   bon jour une course d'après minuit, notée `25:00:00` dans le GTFS. Le « minuit » GTFS est calculé comme midi moins
   12 h, heure de Paris, pour rester juste les jours de changement d'heure.
5. **Les aberrations sont gardées, pas effacées.** Un retard hors de −10 min / +45 min est marqué `aberrant` : visible
   en base, exclu des agrégats.

Défaut du flux mis au jour au passage : environ **15 % des courses** annoncent un arrêt avant le précédent, de 8 à
33 s. Le consommateur le compte à chaque message (`rt.qualite.non_croissantes`), le tableau l'affiche.

## Garanties

- **Rejeu.** Au démarrage, le consommateur relit les 2 dernières heures du topic. Les écritures sont idempotentes
  (clé : course, date de service, arrêt, horaire théorique) : relire ne crée aucun doublon et redonne exactement les
  mêmes passages. La commande `python consommateur.py --verifier 1` le prouve sur la production : elle rejoue une
  heure en mémoire et compare avec la base, sans rien écrire.
- **Tests (CI).** Parseur sur un flux réel enregistré (`tests/donnees/*.pb`), suivi des arrêts et rejeu sur des
  messages dérivés de ce flux, conversion des horaires GTFS au-delà de 24 h, et **jointure dans un vrai TimescaleDB** :
  retard, course d'après minuit, idempotence, course inconnue rejetée, aberration exclue des agrégats. La CI valide
  aussi la configuration Prometheus, le Docker Compose et construit les images.
- **Tableau public sans risque pour la base.** Un visiteur anonyme de Grafana peut techniquement envoyer ses propres
  requêtes : elles passent par un compte `lecteur` en lecture seule, limité aux schémas `rt` et `gtfs`, coupé à 5 s,
  5 connexions au plus ([`grafana/lecteur.sql`](grafana/lecteur.sql)). Testé : suppression, création de table, lecture
  des tables système et requête longue sont refusées. Prometheus et la base ne sont pas exposés sur Internet.

## Exploitation

Budget fixé avant de commencer : au plus **1,1 Go de mémoire** et 5 Go de disque sur le serveur, la moitié de ce qui
restait libre. Chaque conteneur a sa limite :

| Conteneur | Limite | Mesuré |
|---|---|---|
| Redpanda | 384 Mo | 165 Mo |
| TimescaleDB | 320 Mo | 102 Mo |
| Grafana | 400 Mo | 202 Mo |
| Prometheus | 96 Mo | 54 Mo |
| Consommateur | 64 Mo | 32 Mo |
| Producteur | 48 Mo | 29 Mo |
| **Total** | **1 312 Mo** | **584 Mo** |

Grafana 13 ne démarrait pas sous 192 Mo : chacun de ses connecteurs intégrés (CloudWatch, Loki, InfluxDB…) tourne dans
son propre processus. Ils sont désactivés, sauf Postgres et Prometheus.

**Incident du 26/12/2026.** Grafana consommait 35 % d'un cœur en continu, sans charge particulière. Sa limite mémoire
interne (`GOMEMLIMIT`, 120 Mio) était passée sous ce qu'il occupait vraiment (164 Mo) : le ramasse-miettes de Go tournait
en boucle. Limite relevée à 300 Mio et conteneur à 400 Mo : la consommation est tombée à environ 1 % d'un cœur. En
contrepartie, la somme des limites dépasse de 0,2 Go le budget de départ ; la mémoire réellement utilisée reste à la moitié.

Base : 186 Mo, dont 184 Mo de GTFS théorique (1,27 million d'horaires, rechargés en 15 s). Les passages coûtent peu :
le détail est gardé 90 jours, les agrégats au-delà.

Supervision : le tableau montre les messages reçus par minute, le décalage du consommateur et la qualité du flux ;
Prometheus porte deux alertes (aucun message depuis 5 min, plus de 10 messages en attente) ; une ligne de la
[page de statut du portfolio](https://statut.76.13.43.130.sslip.io) suit la fraîcheur des passages.

Coût : **0 €** (serveur déjà en place, données ouvertes, logiciels libres).

## Lancer le projet

```bash
# mots de passe : BASE_MDP, LECTEUR_MDP, GRAFANA_MDP
printf 'BASE_MDP=%s\nLECTEUR_MDP=%s\nGRAFANA_MDP=%s\n' $(openssl rand -hex 20) $(openssl rand -hex 20) $(openssl rand -hex 20) > .env
docker network create coolify            # réseau du proxy Traefik ; retirer les labels pour un usage local
docker compose up -d                      # Redpanda, base, producteur, consommateur, Prometheus, Grafana
docker compose run --rm gtfs              # premier chargement du GTFS (ensuite chaque nuit par cron)
set -a; . ./.env; set +a
docker compose exec -T base psql -U ilevia -d ilevia -v mdp="$LECTEUR_MDP" < grafana/lecteur.sql
docker compose run --rm -T consommateur python consommateur.py --verifier 1   # test de rejeu
```

Tests en local : `pip install pytest gtfs-realtime-bindings confluent-kafka "psycopg[binary]"` puis
`python -m pytest tests` (les tests de jointure demandent une base TimescaleDB dans la variable `BASE`).

## Limites

- **Retard au départ, pas à l'arrivée** : le flux n'annonce que des heures de départ.
- **Dernière annonce, pas passage observé** : le passage est daté par la dernière prévision avant que l'arrêt sorte du
  flux, à 30 s près. Sans positions des véhicules, impossible de faire mieux.
- **Une seule soirée de recul** dans les chiffres ci-dessus ; les comparaisons entre lignes ou entre heures ne valent
  qu'avec plusieurs semaines de collecte.
- **Un seul serveur, une seule partition** : aucune redondance, ce qui suffit pour un flux de 2 messages par minute.
- Hors périmètre : prévoir les retards (c'est l'objet du [projet 29](https://github.com/valentinratigniet-byte/projet-29-prevision-consommation)
  pour la consommation électrique), Kafka Connect et Schema Registry (inutiles pour un flux et un consommateur).
