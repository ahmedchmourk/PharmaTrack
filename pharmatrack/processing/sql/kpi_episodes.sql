-- Durée des anomalies : regroupe les minutes de rupture espacées de 5 min au plus
WITH ruptures AS (
  SELECT *, CASE WHEN unix_timestamp(event_time)
                      - lag(unix_timestamp(event_time)) OVER (PARTITION BY truck_id ORDER BY event_time) <= 300
                 THEN 0 ELSE 1 END AS debut
  FROM silver WHERE is_breach
), episodes AS (
  SELECT *, sum(debut) OVER (PARTITION BY truck_id ORDER BY event_time) AS episode FROM ruptures
)
SELECT truck_id, episode,
       min(event_time)                                       AS debut,
       max(event_time)                                       AS fin,
       (unix_timestamp(max(event_time)) - unix_timestamp(min(event_time))) / 60 + 1 AS duree_min,
       round(max(temp_max), 2)                               AS temp_max,
       first(trip_id, true)                                  AS trip_id,
       first(product, true)                                  AS product,
       max(cargo_value_mad)                                  AS cargo_value_mad
FROM episodes GROUP BY truck_id, episode ORDER BY debut DESC
