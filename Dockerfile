FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps && rm -rf /var/lib/apt/lists/*
ENV SPARK_LOCAL_IP=127.0.0.1
WORKDIR /app
COPY . .
RUN pip install --no-cache-dir '.[spark,dev]'
CMD ["python", "-m", "spark_tuning", "spark"]
