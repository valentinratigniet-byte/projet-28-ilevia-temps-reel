FROM python:3.12-slim
RUN pip install --no-cache-dir "psycopg[binary]==3.3.9"
WORKDIR /app
COPY charger_gtfs.py schema.sql controles.sql ./
USER nobody
CMD ["python", "-u", "charger_gtfs.py"]
