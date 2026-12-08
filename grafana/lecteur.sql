-- Compte de Grafana : les visiteurs anonymes passent par lui, il ne lit que les données du projet.
-- Lancé une fois : docker compose exec -T base psql -U ilevia -d ilevia -v mdp="$LECTEUR_MDP" < grafana/lecteur.sql
select format('create role lecteur login password %L connection limit 5', :'mdp')
 where not exists (select 1 from pg_roles where rolname = 'lecteur') \gexec
alter role lecteur password :'mdp';
alter role lecteur set statement_timeout = '5s';
alter role lecteur set default_transaction_read_only = on;
grant usage on schema rt, gtfs to lecteur;
grant select on all tables in schema rt, gtfs to lecteur;
alter default privileges in schema rt grant select on tables to lecteur;
alter default privileges in schema gtfs grant select on tables to lecteur;
