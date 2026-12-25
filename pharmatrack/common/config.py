"""Configuration centralisée, lue depuis les variables d'environnement (.env)."""
import logging
import os

TEMP_MAX = 8.0          # seuil critique de la chaîne du froid (°C)
TEMP_MIN = 2.0          # en dessous : risque de gel des vaccins (°C)
TEMP_CLOSE = 7.5        # hystérésis : l'alerte est close sous cette valeur
HORIZON_S = 2 * 3600    # horizon de prédiction : 2 heures
SEED = 11               # graine commune (équipe 11) : simulation reproductible

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_USER = os.getenv("MQTT_USER", "pharmatrack")
MQTT_PASSWORD = os.getenv("MQTT_PASSWORD", "")
MQTT_TELEMETRY = "pharmatrack/{truck}/telemetry"
MQTT_TELEMETRY_ALL = "pharmatrack/+/telemetry"
MQTT_COMMANDS = "pharmatrack/commands"

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
TOPIC_TELEMETRY = "iot.telemetry"
TOPIC_ALERTS = "iot.alerts"

CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "localhost")
KEYSPACE = "pharmatrack"

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
S3_KEY = os.getenv("MINIO_ROOT_USER", "pharmatrack")
S3_SECRET = os.getenv("MINIO_ROOT_PASSWORD", "")
BUCKET = os.getenv("LAKE_BUCKET", "pharmatrack")

FLEET_SIZE = int(os.getenv("FLEET_SIZE", "20"))
HISTORY_DAYS = int(os.getenv("HISTORY_DAYS", "30"))
SALT = os.getenv("ANONYMIZATION_SALT", "")


def get_logger(name: str) -> logging.Logger:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)
    logging.getLogger("cassandra").setLevel(logging.CRITICAL)
    return logging.getLogger(name)
