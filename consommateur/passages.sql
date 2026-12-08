-- Étape 3 : passages constatés (hypertable) et agrégats continus. Exécuté à chaque démarrage du consommateur,
-- une instruction à la fois (séparées par « ; » en fin de ligne) : tout est idempotent.
create schema if not exists rt;

-- Un passage = un arrêt sorti du flux. Partition par heure théorique : fixe, donc le rejeu retombe sur la même ligne.
create table if not exists rt.passages (
  heure_theorique timestamptz not null,
  date_service date not null,
  trip_id text not null,
  stop_sequence int not null,
  stop_id text,
  route_id text,
  heure_prevue timestamptz not null,
  retard_s int not null,
  aberrant boolean not null,
  primary key (trip_id, date_service, stop_sequence, heure_theorique));

select create_hypertable('rt.passages', by_range('heure_theorique', interval '1 day'), if_not_exists => true);

-- Détail gardé 90 jours ; les agrégats ci-dessous restent.
select add_retention_policy('rt.passages', interval '90 days', if_not_exists => true);

-- Un constat de qualité par message du flux
create table if not exists rt.qualite (
  flux timestamptz primary key,
  arrets int, passages int, non_apparies int, perdus int, non_croissantes int);

-- Retard par ligne et par heure : le tableau « quelles lignes, à quelle heure »
create materialized view if not exists rt.retard_ligne_heure with (timescaledb.continuous, timescaledb.materialized_only = false) as
select time_bucket('1 hour', heure_theorique) as heure, route_id,
       count(*) as passages,
       avg(retard_s)::int as retard_moyen_s,
       count(*) filter (where retard_s > 180) as plus_de_3_min,
       count(*) filter (where retard_s < -60) as en_avance,
       max(retard_s) as retard_max_s
from rt.passages where not aberrant
group by 1, 2 with no data;

select add_continuous_aggregate_policy('rt.retard_ligne_heure', start_offset => interval '3 days',
       end_offset => interval '1 hour', schedule_interval => interval '15 minutes', if_not_exists => true);

-- Retard par arrêt et par jour : la carte des arrêts
create materialized view if not exists rt.retard_arret_jour with (timescaledb.continuous, timescaledb.materialized_only = false) as
select time_bucket('1 day', heure_theorique, 'Europe/Paris') as jour, stop_id,
       count(*) as passages,
       avg(retard_s)::int as retard_moyen_s,
       count(*) filter (where retard_s > 180) as plus_de_3_min
from rt.passages where not aberrant
group by 1, 2 with no data;

select add_continuous_aggregate_policy('rt.retard_arret_jour', start_offset => interval '3 days',
       end_offset => interval '1 hour', schedule_interval => interval '1 hour', if_not_exists => true);
