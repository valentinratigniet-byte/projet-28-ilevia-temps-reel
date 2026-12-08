-- GTFS théorique d'Ilévia, rechargé chaque nuit. Pas de clé étrangère : une référence manquante
-- est un constat de contrôle (controles.sql), pas une raison de refuser tout le fichier.
create schema if not exists gtfs;

create table if not exists gtfs.routes (
  route_id text primary key, route_short_name text, route_long_name text, route_type int, route_color text);

create table if not exists gtfs.stops (
  stop_id text primary key, stop_name text, stop_lat double precision, stop_lon double precision,
  location_type int, parent_station text);

create table if not exists gtfs.trips (
  trip_id text primary key, route_id text, service_id text, trip_headsign text, direction_id int);

create table if not exists gtfs.calendar_dates (
  service_id text, date date, exception_type int, primary key (service_id, date));

-- arrivee_s / depart_s : secondes depuis minuit du jour de service (peut dépasser 86 400)
create table if not exists gtfs.stop_times (
  trip_id text, stop_sequence int, stop_id text, arrival_time text, departure_time text,
  arrivee_s int, depart_s int, primary key (trip_id, stop_sequence));

create table if not exists gtfs.chargements (
  charge_le timestamptz primary key default now(), etag text, octets int, stop_times int);

create table if not exists gtfs.controles (
  charge_le timestamptz default now(), controle text, nb int, exemple text, primary key (charge_le, controle));
