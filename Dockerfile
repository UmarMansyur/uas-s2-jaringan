FROM python:3.10-slim
WORKDIR /app
COPY requirements.txt pyproject.toml ./
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ src/
COPY sql/ sql/
RUN pip install --no-cache-dir --no-deps .
ENV PYTHONUNBUFFERED=1 COVID_ETL_ROOT=/app
CMD ["python", "-m", "celery", "-A", "covid_etl.celery_app:app", "worker", "--concurrency=1", "-E", "--hostname=etl@%h", "-Q", "etl.control,etl.extract,etl.transform,etl.load,etl.finalize", "--loglevel=INFO"]
