-- Évolution quotidienne de la conformité de la flotte
SELECT event_date                                            AS jour,
       count(*)                                              AS minutes_mesurees,
       round(100 * avg(CAST(is_compliant AS INT)), 2)        AS taux_conformite_pct,
       sum(CAST(is_breach AS INT))                           AS minutes_rupture,
       count(DISTINCT CASE WHEN is_breach THEN truck_id END) AS camions_touches
FROM silver GROUP BY event_date ORDER BY event_date
