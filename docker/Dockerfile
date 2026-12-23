FROM python:3.11-slim

WORKDIR /app

# System deps (dbt-duckdb/duckdb build may need these on some platforms)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential curl git && \
    rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN pip install --no-cache-dir --upgrade pip && pip install --no-cache-dir -r requirements.txt

COPY . .

# Default: run the sample pipeline then start the dashboard
ENV PIPELINE_MODE=sample
ENV LAKEHOUSE_ROOT=/app/data/lake
ENV WAREHOUSE_PATH=/app/data/warehouse/nyc_taxi.duckdb

EXPOSE 8501

CMD ["bash", "-lc", "python -m src.pipeline --mode ${PIPELINE_MODE} && cd dbt_project && dbt seed --profiles-dir . && dbt run --profiles-dir . && dbt test --profiles-dir . && cd /app && streamlit run src/dashboard/app.py --server.address=0.0.0.0 --server.port=8501"]
