FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps && rm -rf /var/lib/apt/lists/*
ENV TZ=UTC
ENV PYTHONUNBUFFERED=1
RUN pip install --no-cache-dir pyspark==3.5.3 pymongo kafka-python
RUN cd $(python -c "import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),'jars'))") && for j in org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar; do curl -fsSLO --retry 5 --retry-delay 5 --retry-all-errors https://repo1.maven.org/maven2/$j || exit 1; done && ls -1 | grep -c -E "spark-sql-kafka|spark-token-provider-kafka|kafka-clients|commons-pool2" | grep -qx 4
RUN pip install --no-cache-dir "numpy<2" && python -c "import numpy; import pyspark.ml.linalg"
# Lac médaillon : Delta Lake 3.3.2 (exige pyspark >=3.5.3,<3.6), JAR posés dans pyspark/jars comme ceux de Kafka
RUN pip install --no-cache-dir delta-spark==3.3.2 && cd $(python -c "import pyspark,os;print(os.path.join(os.path.dirname(pyspark.__file__),'jars'))") && for j in io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar org/apache/hadoop/hadoop-azure/3.3.4/hadoop-azure-3.3.4.jar org/wildfly/openssl/wildfly-openssl/1.0.7.Final/wildfly-openssl-1.0.7.Final.jar; do curl -fsSLO --retry 5 --retry-delay 5 --retry-all-errors https://repo1.maven.org/maven2/$j || exit 1; done && ls -1 | grep -c -E "delta-spark_2.12-3.3.2|delta-storage-3.3.2|hadoop-azure-3.3.4|wildfly-openssl" | grep -qx 4
WORKDIR /scripts
CMD ["sleep", "infinity"]
