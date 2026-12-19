FROM python:3.12-slim-trixie
RUN apt-get -o Acquire::Retries=4 update && apt-get -o Acquire::Retries=4 install -y --no-install-recommends openjdk-21-jre-headless curl && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pip==25.3
RUN pip install --no-cache-dir --timeout 25 --resume-retries 20 pyspark==4.0.1
RUN pip install --no-cache-dir --timeout 25 --resume-retries 12 'pyiceberg[sql-sqlite,pyarrow]==0.10.0' pyarrow==21.0.0
RUN curl -fsSL --retry 5 https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.10.0/iceberg-spark-runtime-4.0_2.13-1.10.0.jar -o /opt/iceberg.jar && \
    curl -fsSL --retry 5 https://repo.maven.apache.org/maven2/org/xerial/sqlite-jdbc/3.49.1.0/sqlite-jdbc-3.49.1.0.jar -o /opt/sqlite.jar
ENV SPARK_LOCAL_IP=127.0.0.1 PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /lab
CMD ["python", "main.py"]
