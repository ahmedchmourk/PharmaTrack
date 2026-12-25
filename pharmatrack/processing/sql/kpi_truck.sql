-- Conformité thermique et exposition par camion
SELECT truck_id,
       first(fridge_model)                                   AS fridge_model,
       first(fridge_age_years)                               AS fridge_age_years,
       count(*)                                              AS minutes_mesurees,
       round(100 * avg(CAST(is_compliant AS INT)), 2)        AS taux_conformite_pct,
       sum(CAST(is_breach AS INT))                           AS minutes_rupture,
       round(avg(temp_mean), 2)                              AS temp_moyenne,
       round(max(temp_max), 2)                               AS temp_max,
       round(avg(vibration_mean), 3)                         AS vibration_moyenne
FROM silver GROUP BY truck_id ORDER BY taux_conformite_pct
