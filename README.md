# NexusDrive-ETL-pipeline-Airflow

Apache Airflow prototype for logistics ETL: fetch delivery and weather files from S3-compatible MinIO, parallelize city-level enrichment with PythonOperator and TaskGroup, combine data with pandas and write the resulting CSV to MinIO.

![Pipeline Architecture](images/Screenshot%20from%202025-11-05%2007-15-36.png)

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Prerequisites](#prerequisites)
- [Setup Instructions](#setup-instructions)
- [Project Structure](#project-structure)
- [Key Components](#key-components)
- [Usage](#usage)
- [Contributing](#contributing)
- [License](#license)

## Overview

This project implements an ETL (Extract, Transform, Load) pipeline using Apache Airflow. The pipeline processes delivery data, weather data, and traffic data, enriches them, and aligns them with Amazon delivery data. The current DAG writes a combined CSV to MinIO; loading that CSV into a separate analytics database is not implemented.

The pipeline is designed to handle multi-city delivery data processing with parallel task execution, ensuring efficient data processing and transformation.

## Pipeline output

The Apache Airflow DAG uses pandas for data cleaning, data normalization and data transformation. It standardizes timestamps, computes ETA, and writes per-city files and a combined CSV to S3-compatible MinIO. The final database load is not implemented by this DAG; the PostgreSQL service in the development Compose stack holds Airflow metadata.

## Features

- **Data Extraction**: Fetches delivery and weather data from MinIO (S3-compatible storage).
- **Data Transformation**: Enriches delivery data with weather, traffic, and vehicle data.
- **Schema alignment:** helper functions describe how another delivery dataset can be aligned; the current DAG consolidates the city datasets.
- **Data Loading:** Stores the combined output in MinIO.

## Prerequisites

- Docker and Docker Compose
- Python 3.8+
- MinIO (S3-compatible storage)
- PostgreSQL

## Setup Instructions

1. **Clone the Repository**:
   ```bash
   git clone https://github.com/Muhammad-Hamza-Khan-03/NexusDrive-ETL-pipeline-Airflow.git
   cd NexusDrive-ETL-pipeline-Airflow
   ```

2. **Configure Environment Variables**:
   Create a `.env` file in the project root with the following variables:
   ```
   AIRFLOW_UID=50000
   AIRFLOW_PROJ_DIR=.
   ENV_FILE_PATH=.env
   ```

3. **Build and Start the Services**:
   ```bash
   docker-compose up --build
   ```

4. **Access Airflow**:
   Open your browser and navigate to `http://localhost:8080`. Sign in with the local credentials configured for your development stack. Do not expose this development instance publicly.

   ![Airflow UI](images/Screenshot%20from%202025-11-05%2007-16-09.png)

5. **Upload Data to MinIO**:
   - Ensure that delivery and weather data files are uploaded to the appropriate MinIO buckets.

6. **Trigger the DAG**:
   - In the Airflow UI, trigger the `etl_delivery_pipeline` DAG.

## Project Structure

```
NexusDrive-ETL-pipeline-Airflow/
├── dags/                    # Airflow DAG definitions
│   ├── nexus_drive_etl_pipeline_DAG.py
│   ├── data_ingest.py       # Data ingestion module
│   ├── data_transformation.py  # Data transformation module
│   └── mock/                # Mock data generators
├── docker-compose.yaml      # Docker Compose configuration
├── Dockerfile              # Docker image definition
├── config/                 # Airflow configuration files
├── plugins/                # Custom Airflow plugins
├── logs/                   # Airflow execution logs
└── images/                 # Documentation images
```

## Key Components

- **MinIO**: Used as the storage backend for delivery and weather data.
- **PostgreSQL:** Holds Airflow’s metadata in the local stack, not the combined output.
- **Airflow**: Orchestrates the ETL pipeline.

## Usage

1. Upload the required data files to MinIO:
   - Delivery data: `Pickup_and_delivery_data/delivery/delivery_<city>.csv`
   - Weather data: `Pickup_and_delivery_data/weather/<city>_weather.csv`
   - Amazon delivery data: `Pickup_and_delivery_data/delivery/amazon_delivery.csv`

2. Trigger the DAG in the Airflow UI.

3. Monitor the DAG execution and verify the combined CSV in MinIO.

   ![DAG Execution View](images/Screenshot%20from%202025-11-05%2007-41-24.png)

### Pipeline Execution Flow

The pipeline processes data for multiple cities (jl, yt, hz, cq, sh) in parallel:
- **Extract**: Downloads delivery and weather data from MinIO for each city
- **Transform**: Enriches delivery data with weather conditions, traffic patterns, and vehicle information
- **Load:** Combines the enriched city datasets and saves the CSV in MinIO

Each city is processed independently in parallel, without implying a production throughput benchmark.

## Contributing

Contributions are welcome! Please fork the repository and submit a pull request.

## License

This project is licensed under the Apache License 2.0. See the [LICENSE](http://www.apache.org/licenses/LICENSE-2.0) file for details.
