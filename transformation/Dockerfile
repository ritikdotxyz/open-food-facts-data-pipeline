FROM eclipse-temurin:17-jre-jammy

# Install Python and pip
RUN apt-get update && \
    apt-get install -y python3 python3-pip && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

RUN pip install uv

COPY pyproject.toml uv.lock ./

RUN uv sync --frozen --no-dev

COPY ./transformation /app/transformation

CMD ["uv", "run", "python", "transformation/bronze_to_silver.py"]