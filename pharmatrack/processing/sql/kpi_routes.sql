-- Performance logistique : durée réelle et retard par liaison
SELECT origin, destination,
       count(*)                                              AS trajets,
       round(avg((unix_timestamp(actual_arrival) - unix_timestamp(departure)) / 3600), 2)       AS duree_moyenne_h,
       round(avg((unix_timestamp(actual_arrival) - unix_timestamp(planned_arrival)) / 60), 1)   AS retard_moyen_min
FROM plannings
WHERE actual_arrival IS NOT NULL AND departure >= (SELECT min(event_time) FROM silver)
GROUP BY origin, destination ORDER BY trajets DESC
