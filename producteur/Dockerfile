FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2 gtfs-realtime-bindings==3.0.0
WORKDIR /app
COPY producteur.py .
USER nobody
CMD ["python", "-u", "producteur.py"]
