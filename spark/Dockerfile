FROM apache/spark:3.5.0-python3

USER root

RUN pip install --no-cache-dir kafka-python==2.0.2

COPY batch_processor.py /app/batch_processor.py

WORKDIR /app

CMD ["/opt/spark/bin/spark-submit", \
     "--master", "local[*]", \
     "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0", \
     "/app/batch_processor.py"]
