FROM apache/spark:3.5.5-python3
USER root
# numpy is pinned explicitly because pyspark.ml (spark/ml/) imports it; pandas
# backs the pandas UDAF in spark/analytics/ (1.5.3 pairs with numpy 1.24 on Python 3.8).
RUN pip3 install --no-cache-dir numpy==1.24.4 pandas==1.5.3 pyarrow==15.0.2 PyYAML==6.0.2 kafka-python==2.2.15 pymongo==4.10.1
# Resolve once when building; runtime driver/executors use the same pinned jars.
# hadoop-aws (S3A) matches the Hadoop 3.3.4 client in Spark 3.5.5; it serves
# streaming checkpoints and the batch landing zone on object storage (GKE).
RUN printf 'print("Connectors resolved")\n' > /tmp/resolve.py && \
    SPARK_LOCAL_IP=127.0.0.1 /opt/spark/bin/spark-submit \
      --conf spark.jars.ivy=/opt/ivy \
      --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.9.0,org.apache.iceberg:iceberg-aws-bundle:1.9.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,org.apache.hadoop:hadoop-aws:3.3.4 \
      --exclude-packages org.apache.hadoop:hadoop-client-runtime,org.apache.hadoop:hadoop-client-api,org.lz4:lz4-java,org.xerial.snappy:snappy-java,org.slf4j:slf4j-api,commons-logging:commons-logging,com.google.code.findbugs:jsr305 \
      /tmp/resolve.py && chmod -R a+rwX /opt/ivy
WORKDIR /opt/hospital-lake
COPY spark ./spark
COPY generators ./generators
COPY sql ./sql
COPY scripts ./scripts
ENV PYTHONPATH=/opt/hospital-lake
USER 185
