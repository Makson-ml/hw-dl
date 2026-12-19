FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir boto3==1.43.123
COPY hw3/02_mapreduce.py /app/hw3.py
COPY hw5/worker.py /app/
USER 10001:10001
ENTRYPOINT ["python", "-u", "-B", "worker.py"]
