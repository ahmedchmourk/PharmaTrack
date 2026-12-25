CREATE KEYSPACE IF NOT EXISTS pharmatrack
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS pharmatrack.trucks (
  truck_id text PRIMARY KEY, home_city text, fridge_model text,
  fridge_age_years double, capacity_kg int);

-- Une partition par camion, l'intervention la plus récente en premier
CREATE TABLE IF NOT EXISTS pharmatrack.maintenance_by_truck (
  truck_id text, performed_at timestamp, kind text, cost_mad int,
  PRIMARY KEY (truck_id, performed_at)) WITH CLUSTERING ORDER BY (performed_at DESC);

CREATE TABLE IF NOT EXISTS pharmatrack.plannings_by_truck (
  truck_id text, departure timestamp, trip_id text, origin text, destination text,
  hospital text, product text, cargo_value_mad int, distance_km double, driver_name text,
  planned_arrival timestamp, actual_arrival timestamp,
  PRIMARY KEY (truck_id, departure)) WITH CLUSTERING ORDER BY (departure DESC);
