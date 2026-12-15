FROM apache/kafka:3.9.1 AS connector
COPY worker.properties source.properties /etc/rainpulse/
ENTRYPOINT ["/opt/kafka/bin/connect-standalone.sh","/etc/rainpulse/worker.properties","/etc/rainpulse/source.properties"]

FROM apache/spark:3.5.6-scala2.12-java17-python3-ubuntu AS processor
USER root
WORKDIR /opt/spark/jars
ADD https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.12/3.3.2/delta-spark_2.12-3.3.2.jar ./
ADD https://repo.maven.apache.org/maven2/io/delta/delta-storage/3.3.2/delta-storage-3.3.2.jar ./
ADD https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.6/spark-sql-kafka-0-10_2.12-3.5.6.jar ./
ADD https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.6/spark-token-provider-kafka-0-10_2.12-3.5.6.jar ./
ADD https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar ./
ADD https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar ./
WORKDIR /tmp
COPY bronze.py /opt/rainpulse/bronze.py
ENTRYPOINT ["/opt/spark/bin/spark-submit","--master","local[1]","--driver-memory","480m","--driver-java-options","-XX:+UseSerialGC -XX:ActiveProcessorCount=1 -Xss512k","/opt/rainpulse/bronze.py"]
