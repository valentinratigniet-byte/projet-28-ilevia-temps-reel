-- Contrôles du GTFS théorique, exécutés après chaque chargement. Un constat par ligne, avec un exemple.
with suite as (
  select trip_id, stop_sequence, arrivee_s, depart_s,
         lag(depart_s) over (partition by trip_id order by stop_sequence) as depart_precedent
  from gtfs.stop_times
)
insert into gtfs.controles (controle, nb, exemple)
select 'heures_non_croissantes', count(*), min(trip_id || ' arrêt ' || stop_sequence)
  from suite where arrivee_s < depart_precedent
union all
select 'arrivee_apres_depart', count(*), min(trip_id || ' arrêt ' || stop_sequence)
  from gtfs.stop_times where arrivee_s > depart_s
union all
select 'arret_inconnu', count(*), min(st.stop_id)
  from gtfs.stop_times st left join gtfs.stops s using (stop_id) where s.stop_id is null
union all
select 'course_sans_ligne', count(*), min(t.trip_id)
  from gtfs.trips t left join gtfs.routes r using (route_id) where r.route_id is null
union all
select 'horaire_sans_course', count(*), min(st.trip_id)
  from gtfs.stop_times st left join gtfs.trips t using (trip_id) where t.trip_id is null
union all
-- information, pas une erreur : nombre de courses prévues aujourd'hui (sert à l'étape 3)
select 'info_courses_aujourdhui', count(*), null
  from gtfs.trips t join gtfs.calendar_dates c using (service_id)
  where c.date = (now() at time zone 'Europe/Paris')::date and c.exception_type = 1;
