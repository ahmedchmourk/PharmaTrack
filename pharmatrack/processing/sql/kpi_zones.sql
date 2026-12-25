-- Zones à risque : maille géographique de 0,5° rattachée à la ville la plus proche
WITH mailles AS (
  SELECT round(lat * 2) / 2 AS lat, round(lon * 2) / 2 AS lon,
         count(*) AS minutes_mesurees, sum(CAST(is_breach AS INT)) AS minutes_rupture
  FROM silver GROUP BY 1, 2
), proches AS (
  SELECT m.*, c.city, row_number() OVER (PARTITION BY m.lat, m.lon
         ORDER BY pow(m.lat - c.city_lat, 2) + pow(m.lon - c.city_lon, 2)) AS rang
  FROM mailles m CROSS JOIN cities c
)
SELECT city AS zone, lat, lon, minutes_mesurees, minutes_rupture,
       round(100 * minutes_rupture / minutes_mesurees, 2) AS taux_rupture_pct
FROM proches WHERE rang = 1 AND minutes_mesurees >= 60
ORDER BY taux_rupture_pct DESC
