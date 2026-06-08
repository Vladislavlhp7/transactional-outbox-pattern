FROM python:3.11-slim

WORKDIR /app_dir
COPY app/requirements.txt .
RUN pip install -r requirements.txt

COPY alembic.ini .
COPY migrations/ ./migrations/
COPY app/ ./app/
ENV PYTHONPATH=/app_dir
