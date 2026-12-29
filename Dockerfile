FROM python:3.12-slim

WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir flask==3.1.2 requests==2.32.3 gunicorn==23.0.0

COPY wecom_crypto.py komari_client.py app.py ./

EXPOSE 8092
CMD ["gunicorn", "--bind", "0.0.0.0:8092", "--workers", "2", "--threads", "4", "--timeout", "60", "app:app"]
