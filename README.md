# Retail Data Warehouse Pipeline

End-to-end data engineering project: CSV → Python/pandas → PostgreSQL → Apache Airflow

## Tech Stack
- Python + pandas
- PostgreSQL (retail_dwh)
- Apache Airflow
- Docker

## How to Run
1. Place CSV files in `data/`
2. Run: `docker-compose up -d`
3. Open: http://localhost:8080 (admin / admin)
4. Trigger the `retail_sales_workflow` DAG
