# LA28 BigQuery Dataform Ingestion Pipeline

This Dataform project provides a cloud-native, declarative ELT ingestion solution for Google BigQuery that achieves the exact same objectives as the notebook pipeline:
1. Automatically ensures BigQuery datasets exist for each GCS folder under `gs://la28-demo2`.
2. Ingests each Parquet file into a corresponding BigQuery table named after the file.
3. Automatically detects schemas and data types directly from the Parquet metadata.
4. Provides full dependency tracking (`hasOutput: true`) allowing downstream Dataform transformation models (staging, marts, dimensions, assertions) to consume the ingested tables.

---

## 1. Project Structure

```
dataform/
├── workflow_settings.yaml       # Project ID, default dataset, location, and Dataform core version
├── package.json                 # Dependency on @dataform/core
├── .df-credentials.json         # BigQuery execution credentials for local/CLI runs
├── includes/
│   └── gcs_config.js            # Configuration constants and GCS URI helpers
├── definitions/
│   ├── Arrivals_and_Departures/
│   │   └── dim_and_routes.sqlx
│   ├── Event_Management/
│   │   └── dim_venues.sqlx
│   ├── Games_Demand_Model/
│   │   └── dim_sub_stakeholder_category.sqlx
│   └── Sport/
│       └── dim_sessions.sqlx
└── sync_dataform_from_gcs.py    # Automated utility to detect new GCS folders/files and generate SQLX files
```

---

## 2. Ingestion Pattern (`type: "operations"` with `hasOutput: true`)

Each `.sqlx` file uses BigQuery's native `LOAD DATA` combined with Dataform's output tracking:

```sqlx
config {
  type: "operations",
  hasOutput: true,
  schema: "Arrivals_and_Departures",
  name: "dim_and_routes",
  tags: ["la28_ingestion", "arrivals_and_departures"]
}

-- Step 1: Ensure dataset exists in the designated BigQuery region
CREATE SCHEMA IF NOT EXISTS `${self().database}.${self().schema}`
OPTIONS (location = 'US');

-- Step 2: Ingest all Parquet files under the folder with schema auto-detection
LOAD DATA OVERWRITE ${self()}
FROM FILES (
  format = 'PARQUET',
  uris = ['gs://la28-demo2/Arrivals_and_Departures/*.parquet']
);
```

### Why this approach is optimal:
- **Folder Wildcard Support**: Using `uris = ['gs://la28-demo2/<folder>/*.parquet']` automatically loads every Parquet file in that folder (including split/sharded files).
- **Idempotent Full Replace**: `LOAD DATA OVERWRITE` completely replaces the table records on each load execution, preventing duplicates.
- **Serverless & Fast**: BigQuery performs the load directly from GCS across Google's petabit network without any compute VM or intermediate data transfers.
- **Auto-Schema Inference**: Parquet schema headers define the column names and data types automatically.
- **Idempotent**: `LOAD DATA OVERWRITE` ensures scheduled executions produce consistent, reproducible state.
- **Downstream Dataform Referencing**: Because `hasOutput: true` is configured, other Dataform SQLX models can reference the ingested tables:
  ```sql
  SELECT * FROM ${ref("Arrivals_and_Departures", "dim_and_routes")}
  ```

---

## 3. How to Deploy to Google Cloud Dataform

### Step 1: Create a Dataform Repository
In the Google Cloud Console:
1. Navigate to **BigQuery** > **Dataform**.
2. Click **Create Repository**:
   - **Repository ID**: `la28-bq-ingestion`
   - **Region**: `us-central1` (or your preferred region)
3. Connect your Git repository (GitHub, GitLab, or Cloud Source Repositories).

Alternatively, using `gcloud`:
```bash
gcloud dataform repositories create la28-bq-ingestion \
    --location="us-central1" \
    --project="outwaterdemo-da1"
```

### Step 2: Grant Dataform Service Account Permissions
Dataform uses a default service account `service-<PROJECT_NUMBER>@gcp-sa-dataform.iam.gserviceaccount.com`.
Grant it:
- `roles/bigquery.admin` or `roles/bigquery.dataEditor` + `roles/bigquery.jobUser`
- `roles/storage.objectViewer` on `gs://la28-demo2`

```bash
PROJECT_NUMBER=$(gcloud projects describe outwaterdemo-da1 --format="value(projectNumber)")

gcloud projects add-iam-policy-binding outwaterdemo-da1 \
    --member="serviceAccount:service-${PROJECT_NUMBER}@gcp-sa-dataform.iam.gserviceaccount.com" \
    --role="roles/bigquery.admin"

gcloud storage buckets add-iam-policy-binding gs://la28-demo2 \
    --member="serviceAccount:service-${PROJECT_NUMBER}@gcp-sa-dataform.iam.gserviceaccount.com" \
    --role="roles/storage.objectViewer"
```

---

## 4. Scheduling Dataform Workflows

### Option A: Native Dataform Workflow Configurations (Cloud Console)
1. In your Dataform repository, navigate to **Release & Scheduling Configurations**.
2. Create a **Release Configuration**:
   - Name: `production`
   - Git commit: `main`
   - Frequency: Daily or on-demand
3. Create a **Workflow Configuration**:
   - Name: `daily-parquet-ingest`
   - Release configuration: `production`
   - Frequency: e.g. `0 2 * * *` (Daily at 2:00 AM)
   - Included tags: `la28_ingestion`

### Option B: Cloud Composer (Apache Airflow) DAG
Execute Dataform compilations and invocations inside an Airflow DAG:

```python
from datetime import datetime
from airflow import DAG
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)

with DAG(
    "dataform_la28_ingestion",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag:

    create_compilation = DataformCreateCompilationResultOperator(
        task_id="create_compilation",
        project_id="outwaterdemo-da1",
        region="us-central1",
        repository_id="la28-bq-ingestion",
        compilation_result={
            "git_commitish": "main",
        },
    )

    invoke_workflow = DataformCreateWorkflowInvocationOperator(
        task_id="invoke_workflow",
        project_id="outwaterdemo-da1",
        region="us-central1",
        repository_id="la28-bq-ingestion",
        workflow_invocation={
            "compilation_result": "{{ task_instance.xcom_pull('create_compilation')['name'] }}",
            "invocation_config": {
                "included_tags": ["la28_ingestion"],
            },
        },
    )

    create_compilation >> invoke_workflow
```

---

## 5. Synchronizing New GCS Folders & Files

When new folders or Parquet files are added to `gs://la28-demo2`, run:

```bash
python3 dataform/sync_dataform_from_gcs.py \
    --bucket la28-demo2 \
    --project-id outwaterdemo-da1 \
    --location US
```

This dynamically creates any missing `.sqlx` definitions in `dataform/definitions/<folder>/<table_name>.sqlx`.
