FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2 gtfs-realtime-bindings==3.0.0 "psycopg[binary]==3.3.9"
WORKDIR /app
COPY consommateur.py passages.sql .
USER nobody
CMD ["python", "-u", "consommateur.py"]
