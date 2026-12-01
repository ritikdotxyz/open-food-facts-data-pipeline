
FROM python:3.12-slim

RUN pip install --no-cache-dir uv

WORKDIR /app

COPY pyproject.toml uv.lock ./

RUN uv sync --frozen --no-dev

COPY ./orchestration/dags ./dags

ENV AIRFLOW_HOME=/app/airflow
ENV PATH="/app/.venv/bin:$PATH"

EXPOSE 8080

CMD ["uv", "run", "--no-sync", "airflow", "standalone"]
