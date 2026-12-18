FROM python:3.12.10-slim
RUN pip install --no-cache-dir confluent-kafka==2.9.0 'psycopg[binary]==3.2.9'
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
