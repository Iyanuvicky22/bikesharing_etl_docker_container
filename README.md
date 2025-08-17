# Bikeshare_ETL_pipeline

The Bikesharing ETL Pipeline project is a data engineering solution designed to automate the process of extracting, transforming, and loading (ETL) Capital Bikeshare trip data. The goal is to build a comprehensive data pipeline that handles large-scale data processing, enables real-time data analysis, identification of anomalies, and provides an interactive platform for data visualization.

This is a Dockerized, end-to-end data engineering project that ingests, processes, and visualizes Capital Bikeshare data. It features a scheduled ETL pipeline, real-time data flagging, partitioned storage in locally and a postgres database.


## Project Goals

* Schedule weekly data ingestion and transformation jobs via Airflow
* Store cleaned datasets as partitioned Parquet files locally
* Simulate real-time alerts for critical ride patterns
* Deploy the entire stack using Docker Compose


## Tech Stack

| Component            | Tool/Technology                |
| -------------------- | ------------------------------ |
| Dependency Mgt       | Poetry                         |
| Workflow Management  | Apache Airflow                 |
| Data Processing      | Pandas                         |
| Storage              | Parquet                        |
| Real-Time Simulation | Python generators              |
| Database             | PostgreSQL                     |
| Containerization     | Docker, Docker Compose         |


## Project Structure

```
etl_cap_stone/
airflow-project/
│
├── dags/                        # DAGs (Directed Acyclic Graphs) for workflows
│   ├── logs/                    # Airflow & custom logs
│   ├── __init__.py                 
│   │   └── logger.py            # Custom Python logger utility
│   └── bikeshare_etl.py         # Dag python file
│
├── dockerfile                   # Dockerfile setup
│
├── config/                      # Configuration files
│   └── airflow.cfg              # Airflow configuration
│
├── docker-compose.yaml          # Docker Compose file (scheduler, apiserver, db, triggerer.)
├── .env                         # Environment variables (DB connection, Airflow UID/GID, etc.)
├── .gitignore                   # Git ignore rules
├── requirements.txt             # Python dependencies
├── README.md                    # Project documentation
│
└── tests/                       # Unit and integration tests for DAGs/operators
                        

```

### Airflow Schedule
![alt text](pictures/airflow_scheduler.png)

### Bikesharing Heatmap PNG
![alt text](pictures/bikesharing_heatmap.png)

### Bikesharing Heatmap HTML
-[text](pictures/heatmap_q.html)

## Setup Instructions

### 1. Clone the Repository

```bash
git clone https://github.com/Data-Epic/bikesharing_etl_adedoyin.git
cd bikesharing_etl_adedoyin
```

### 2. Build and Launch Containers

```bash
docker build -t dev_apache_airflow:2.8.4 .
docker-compose up --build -d
```

### 3. Access the Interfaces

| Service    | URL                                            | Default Login                     |
| ---------- | ---------------------------------------------- | --------------------------------- |
| Airflow    | [http://localhost:8080](http://localhost:8080) | admin / admin                     |



## Running the ETL Pipeline

1. Go to Airflow UI at `http://localhost:8080`
2. Trigger the DAG: `bikeshare_etl`
3. Monitor each task and view logs


## Real-Time Flagging
* Simulates alerts for:
  * Rides over 45 minutes
  * Casual rides starting at midnight
* Implemented with a generator inside the DAG
* Alerts are printed in logs for tracking unusual patterns


## Output Data
* Cleaned and transformed `.parquet` files
* Partitioned by:
  * `member_casual`
  * `week_number`
* Load dataset in a PostgreSQL database.

## Arowosegbe Victor Iyanuoluwa
