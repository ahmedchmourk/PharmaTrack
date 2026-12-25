# PharmaTrack

Suivi prédictif de la chaîne du froid des vaccins (2 °C à 8 °C) : capteurs IoT, traitement Edge, Kafka, data lake Parquet, PySpark, Cassandra, Random Forest et tableau de bord Streamlit. Projet de l'équipe 11, SDBDIA 3ᵉ année.

> Les capteurs, la flotte et les données d'entreprise sont **simulés**. Tout le reste (broker, base, lake, Spark, modèle) est réellement exécuté.

![Tableau de bord](docs/img/direct.png)

## Démarrer

Prérequis : Docker avec Compose, au moins 8 Go de mémoire alloués à Docker et 10 Go de disque.

```bash
cp .env.example .env        # puis changer les mots de passe
docker compose up -d --build
```

La flotte apparaît après environ 1 minute. Les indicateurs et le modèle suivent après 2 à 3 minutes : le premier passage traite 30 jours d'historique (environ 878 000 lignes).

| Interface | Adresse |
|---|---|
| Tableau de bord | http://localhost:8501 |
| Spark | http://localhost:8080 |
| MinIO (API S3) | http://localhost:9000 |

Arrêt : `docker compose down`. Ajouter `-v` efface aussi les données.

## Architecture

```mermaid
flowchart LR
  S[Capteurs simulés<br/>1 mesure/s/camion] -->|MQTT| E[Passerelle Edge<br/>filtre, moyenne 1 min, alerte > 8 °C]
  E -->|iot.telemetry, iot.alerts| K[Kafka]
  K -->|temps réel| D[Streamlit]
  K -->|Structured Streaming| B[(Bronze)]
  C[(Cassandra<br/>maintenance, plannings)] -->|batch| B
  B -->|qualité + jointure| V[(Silver)]
  V -->|Spark SQL, variables| G[(Gold)]
  G --> R[Random Forest] --> G
  G --> D
```

Bronze, Silver et Gold sont des dossiers Parquet dans MinIO.

| Capacité | Implémentation | Code |
|---|---|---|
| A1 Acquisition IoT | Simulateur physique : température, humidité, GPS, porte, vibrations | [iot/](pharmatrack/iot) |
| A2 Données d'entreprise | Cassandra : camions, maintenance, plannings | [ingestion/](pharmatrack/ingestion) |
| A3 Edge | Filtrage, agrégation, alerte locale, file d'attente sur disque | [edge/](pharmatrack/edge) |
| A4 Stockage | MinIO, Parquet, zones Bronze / Silver / Gold | [stream_bronze.py](pharmatrack/processing/stream_bronze.py) |
| A5 Traitement distribué | PySpark : contrôle qualité, jointure IoT × Cassandra, KPI SQL | [processing/](pharmatrack/processing) |
| A6 Résultat métier | Random Forest à 2 h et tableau de bord | [ml/](pharmatrack/ml), [dashboard/](pharmatrack/dashboard) |

## Choix techniques

- **L'alerte ne dépend pas du Cloud.** L'Edge la journalise localement, puis l'envoie. Si Kafka est coupé, les messages attendent dans SQLite et repartent au retour du broker.
- **Livraison au moins une fois, puis dédoublonnage.** Chaque agrégat porte un `event_id` ; Spark écarte les doublons dans Silver.
- **Rien n'est jeté en silence.** Une ligne refusée va dans `silver/quarantine` avec son motif.
- **Jointure « as-of ».** À l'instant t, une ligne ne voit que la maintenance déjà effectuée.
- **Pas de fuite de données.** Les variables regardent `[t − 1 h, t]`, la cible `]t, t + 2 h]`. Le découpage est chronologique, avec 2 h supprimées à chaque frontière. Un test vérifie que modifier le futur ne change aucune variable.
- **Données personnelles.** Le nom du chauffeur est pseudonymisé (SHA-256 salé) avant d'entrer dans le lake.

## Résultats mesurés

Mesures du 25/12/2026 sur un portable Apple Silicon (Docker : 10 cœurs, 7,7 Go). Elles varient selon la machine et l'historique généré.

**Modèle**, sur les 4,5 derniers jours, jamais vus à l'entraînement. Le seuil est fixé sur la validation pour qu'au plus 5 % du temps sain déclenche une fausse alerte.

| | PR-AUC | ROC-AUC | Précision | Ruptures annoncées | Avance médiane |
|---|---|---|---|---|---|
| Random Forest | 0,31 | 0,93 | 23 % | 24 / 25 | 22,5 min |
| Seuil simple sur la température | 0,05 | 0,65 | 8 % | 19 / 25 | 5 min |
| Découpage aléatoire (fuite, non retenu) | 0,44 | 0,95 | – | – | – |

**Latence et charge**

| Mesure | Résultat |
|---|---|
| Mesure capteur → alerte Edge | 1 ms (médiane), 2 ms (p99) |
| Mesure capteur → consommateur Kafka | 7,8 ms (médiane), 13,4 ms (p99) |
| Kafka à 10 000 msg/s | 4,8 ms (médiane), 8,7 ms (p99) |
| Kafka, débit maximal observé | environ 380 000 msg/s |
| Réduction du volume par l'Edge | 96 % (1 064 Ko → 40 Ko) |
| Spark, 3 millions de lignes | 3,62 s (1 cœur), 2,22 s (2 cœurs), 1,39 s (4 cœurs) |

**Résilience.** Kafka arrêté 40 s : alerte locale émise, 21 messages en attente, tous livrés 8 s après le retour. Master Spark redémarré : reprise automatique en 80 s environ, sans minute manquante ni doublon.

## Démonstration

Dans la barre latérale du tableau de bord, choisir un camion et « Arrêt du froid, porte ouverte ». L'alerte apparaît en 3 à 6 minutes selon la température extérieure ; le score de risque monte avant. Lancer la panne au début de la présentation.

## Commandes

| Commande | Rôle |
|---|---|
| `make test` | Tests unitaires |
| `make check` | Contrôle de chaque étage de la chaîne démarrée |
| `make bench` | Mesures de charge et de latence |
| `make retrain` | Réentraînement sur toutes les données |

## Limites

- Les performances du modèle valent pour le simulateur. Des données réelles demanderaient un nouvel entraînement et une nouvelle évaluation.
- Le test ne compte que 25 ruptures, et environ 3 minutes signalées sur 4 ne sont pas suivies d'une rupture.
- Le score est un classement du risque, pas une probabilité calibrée.
- Kafka, Cassandra et MinIO tournent sur un seul nœud, sans réplication. Kafka et Cassandra n'ont pas d'authentification ; leurs ports ne sont ouverts que sur la machine locale.
- Le simulateur publie en MQTT QoS 0 : une coupure entre capteur et Edge fait perdre des mesures. La garantie de livraison commence à l'Edge.
- MinIO n'est plus maintenu par son éditeur. Le projet utilise l'image de Chainguard ; `MINIO_IMAGE` dans `.env` permet d'en changer.
