FROM python:3.12.10-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY safefog safefog
COPY tests tests
COPY experiments experiments
ENTRYPOINT ["python", "-m", "safefog.runtime"]
