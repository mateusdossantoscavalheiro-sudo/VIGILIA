FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
COPY dashboard/requirements.txt ./requirements-dashboard.txt
COPY ml-anomaly/requirements.txt ./requirements-ml.txt
RUN pip install --no-cache-dir -r requirements-dashboard.txt -r requirements-ml.txt

COPY oee-engine/ ./oee-engine/
COPY ml-anomaly/ ./ml-anomaly/
COPY dashboard/ ./dashboard/

EXPOSE 8000
CMD ["python", "dashboard/app.py"]
