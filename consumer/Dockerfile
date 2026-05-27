FROM python:3.11-slim

RUN groupadd -r appuser && useradd -r -g appuser appuser

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY consumer.py .

# /data is where SQLite writes — mounted as emptyDir in Kubernetes
RUN mkdir -p /data && chown -R appuser:appuser /app /data
USER appuser

ENV PYTHONUNBUFFERED=1

CMD ["python", "consumer.py"]
