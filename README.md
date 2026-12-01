# Open Food Facts Data Platform

An end-to-end data engineering project that collects, processes, and prepares large-scale food product data from [Open Food Facts](https://world.openfoodfacts.org/) for analytics.

## Overview

The project uses Python to ingest product data and stores raw datasets in Amazon S3. PySpark is used to clean, validate, deduplicate, and transform raw data into structured Parquet files.

The data lake follows a Bronze–Silver–Gold architecture, providing a foundation for scalable data processing and analytical workloads.

## Technologies

- Python
- PySpark
- Amazon S3
- AWS Glue
- Amazon Athena
- dbt
- Apache Airflow
- Docker
- uv

## Architecture

- **Bronze:** Stores raw product data ingested from Open Food Facts.
- **Silver:** Contains cleaned, validated, and transformed product data in Parquet format.
- **Gold:** Contains analytical datasets designed for reporting and analysis.

## Project Goals

- Build a scalable data ingestion pipeline.
- Process large datasets using PySpark.
- Implement a Bronze–Silver–Gold data lake architecture.
- Enable SQL-based analytics using Amazon Athena.
- Build analytical data models using dbt.
- Automate pipeline execution using Apache Airflow.

## Data Source

- Open Food Facts: https://world.openfoodfacts.org/
- API Documentation: https://openfoodfacts.github.io/documentation/