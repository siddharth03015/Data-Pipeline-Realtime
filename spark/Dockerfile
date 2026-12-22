FROM apache/spark:3.5.1

USER root

RUN python3 -m pip install --no-cache-dir psycopg2-binary==2.9.9
RUN mkdir -p /home/spark/.ivy2/cache /home/spark/.ivy2/jars && chown -R spark:spark /home/spark/.ivy2
RUN mkdir -p /tmp/spark-checkpoints && chown -R spark:spark /tmp/spark-checkpoints

WORKDIR /app

COPY spark/spark_consumer.py .

USER spark

ENV HOME=/home/spark

CMD ["/opt/spark/bin/spark-submit", "--master", "local[*]", "--conf", "spark.jars.ivy=/home/spark/.ivy2", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1", "spark_consumer.py"]