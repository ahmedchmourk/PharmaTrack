-- Fréquence des alertes levées par l'Edge ; une alerte produit deux messages (ouverture, clôture)
SELECT truck_id, kind,
       count(DISTINCT alert_id)                              AS alertes,
       round(max(temperature), 2)                            AS temp_max,
       round(avg(CASE WHEN status = 'CLOSE' THEN duration_s END) / 60, 1) AS duree_moyenne_min
FROM alerts WHERE truck_id LIKE 'TRK-%'
GROUP BY truck_id, kind ORDER BY alertes DESC
