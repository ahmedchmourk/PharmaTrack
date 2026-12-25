FROM apache/spark:3.5.6-scala2.12-java17-python3-ubuntu
USER root
# Connecteurs intégrés à l'image : aucun téléchargement au démarrage
RUN set -e; cd /opt/spark/jars; for jar in \
    org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.6/spark-sql-kafka-0-10_2.12-3.5.6.jar \
    org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.6/spark-token-provider-kafka-0-10_2.12-3.5.6.jar \
    org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
    org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar \
    org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
    com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar \
    com/datastax/spark/spark-cassandra-connector-assembly_2.12/3.5.1/spark-cassandra-connector-assembly_2.12-3.5.1.jar; \
  do echo "https://repo1.maven.org/maven2/$jar"; done | xargs -P 7 -n 1 curl -fsSLO --retry 3; chmod 644 ./*.jar
COPY docker/requirements-spark.txt /tmp/
RUN pip3 install --no-cache-dir -r /tmp/requirements-spark.txt
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PATH=$PATH:/opt/spark/bin \
    PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
WORKDIR /app
COPY pharmatrack ./pharmatrack
COPY benchmarks ./benchmarks
COPY tests ./tests
USER spark
