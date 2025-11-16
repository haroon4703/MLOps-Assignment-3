# NASA APOD ETL - MLOps Assignment 3

## Overview
This project delivers a daily, reproducible ETL pipeline that ingests NASA's Astronomy Picture of the Day feed, normalizes the payload, stores it inside PostgreSQL, and versions the resulting CSV export with DVC + Git. Everything is containerized with Docker and orchestrated by Apache Airflow so the entire workflow can be reproduced with a single command.

## Architecture
```
              +-----------------------------+
              |     Apache Airflow DAG      |
              |  (extract -> transform -> ..)  |
              +--------------+--------------+
                             |
                             v
        +---------+    +-----------+    +-------------------+
        |  NASA   | -> |  Extract  | -> |   Transform (DF)  |
        |  APOD   |    +-----------+    +-------------------+
        +---------+                            |
                                               v
                               +------------------------------+
                               | Load -> Postgres + CSV export |
                               +------------------------------+
                                               |
                                               v
                   +-----------------+    +-------------------+
                   |   DVC tracking  | -> |   Git commit/push |
                   +-----------------+    +-------------------+
```

## Prerequisites
- Docker Desktop + docker-compose v2
- Git installed locally
- NASA does not require credentials for `DEMO_KEY`, but you can swap a personal key in the DAG if needed.
- (First run only) Initialize DVC and Git remotes:
  ```bash
  dvc init
  git add .dvc .dvcignore
  git commit -m "Initialize DVC"
  ```

## Setup & Usage
1. **Clone and configure environment variables**
   - Create a `.env` file in the project root to hold Git credentials for Airflow:
     ```
     GIT_USER_NAME=apod-bot
     GIT_USER_EMAIL=bot@example.com
     GIT_REMOTE_URL=https://<token>:x-oauth-basic@github.com/<user>/<repo>.git
     AIRFLOW_ADMIN_USERNAME=admin
     AIRFLOW_ADMIN_PASSWORD=admin
     AIRFLOW_ADMIN_EMAIL=admin@example.com
     ```
   - The `.env` file is automatically loaded inside the Airflow containers via `python-dotenv`.

2. **Build and launch the stack**
   ```bash
   docker-compose build
   docker-compose run --rm airflow-init    # database migration + admin user (first run only)
   docker-compose up -d
   ```
   The default services include Airflow webserver, scheduler, triggerer, and Postgres.

3. **Access Airflow UI**
   - Visit `http://localhost:8080`
   - Log in with the credentials defined in the `.env` (defaults are `admin` / `admin`)
   - Locate `apod_pipeline_dag`, unpause it if needed, and trigger a manual run to validate the stack.

4. **Inspect results**
   - PostgreSQL table: connect to `localhost:5432` (user/password `airflow`) and query `apod_data`.
   - CSV artifact: check `data/apod_data.csv` in the repo; it is tracked by DVC.
   - Git history: every successful run commits `data/apod_data.csv.dvc` with the latest version and pushes to the configured remote.

## DAG Breakdown
1. **extract_apod** - Downloads the raw NASA APOD JSON payload and keeps it in XCom for downstream steps.
2. **transform_apod** - Pulls the JSON blob, enforces the schema (`date`, `title`, `url`, `explanation`), and prepares a clean row.
3. **load_apod** - Loads the normalized row into PostgreSQL (upsert semantics) and refreshes `data/apod_data.csv`.
4. **dvc_track** - Runs `dvc add data/apod_data.csv --force` to capture the new artifact version.
5. **git_commit** - Adds `data/apod_data.csv.dvc`, commits with the message "Updated APOD data", and pushes to the configured Git remote.

## How DVC & Git Work Together
- The raw CSV lives outside Git thanks to `.gitignore`.
- Each pipeline run re-adds the CSV to DVC, which updates `data/apod_data.csv.dvc` (lightweight pointer file).
- The Git commit task only stages the `.dvc` metadata, so the repo history tracks the lineage of every APOD snapshot while the heavy data stays in the DVC cache or remote storage of your choice.

## Notes for Astronomer Deployments
- The project uses only standard Airflow constructs (PythonOperators + BashOperator), so you can drop the DAG, `requirements.txt`, and supporting files into an Astronomer project.
- Configure the same environment variables (Postgres creds, Git remote, NASA key if customized) via Astronomer's `astrocloud env` or Kubernetes secrets.
- Ensure the Astronomer deployment includes the `dvc` and `git` binaries by mirroring the Dockerfile additions in your Astronomer image.

## Operational Tips
- To monitor Airflow logs locally: `docker-compose logs -f airflow-scheduler`
- To tear everything down: `docker-compose down -v`
- Run `dvc status` locally at any time to confirm the working tree matches the metadata that Airflow committed.
