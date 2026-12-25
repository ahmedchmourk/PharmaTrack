.PHONY: up down logs test check bench retrain
.env:
	cp .env.example .env
up: .env            ## Construit et démarre toute la chaîne
	docker compose up -d --build
down:               ## Arrête la chaîne (les données sont conservées)
	docker compose down
logs:
	docker compose logs -f --tail 50 simulator edge spark-streaming spark-pipeline
test:               ## Tests unitaires (Edge, simulateur, PySpark, anti-fuite)
	docker build -q -t pharmatrack/spark -f docker/spark.Dockerfile .
	docker run --rm -e PYSPARK_PYTHON=python3 pharmatrack/spark python3 -m pytest -p no:cacheprovider
check:              ## Vérifie la chaîne en fonctionnement, capteur -> prédiction
	docker compose exec dashboard python -m benchmarks.check_e2e
bench:              ## Mesures de charge et de latence
	docker compose exec dashboard python -m benchmarks.bench_kafka
	docker compose exec dashboard python -m benchmarks.bench_alert
	for n in 1 2 4; do docker run --rm pharmatrack/spark spark-submit --driver-memory 2g /app/benchmarks/bench_spark.py $$n | grep RESULT; done
retrain:            ## Passage complet avec réentraînement du modèle
	docker compose stop spark-pipeline
	docker compose run --rm spark-pipeline spark-submit --master spark://spark-master:7077 --driver-memory 640m /app/pharmatrack/run.py processing.pipeline --once --full --retrain
	docker compose start spark-pipeline
