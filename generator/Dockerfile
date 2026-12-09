FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY events/ events/
COPY catalog/catalog.parquet catalog/rates.json catalog/

CMD ["python", "events/generator.py"]
