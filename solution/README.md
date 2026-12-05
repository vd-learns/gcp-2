#### 1. Check Project ID

---

Run in Google Cloud Shell:

```bash
gcloud config get-value project
```

---

#### 2. Create BigQuery Datasets

---

Create the following datasets in the same location as your GCS bucket (e.g., `us-central1`).

- `bronze`
- `silver`
- `gold`
- `control`

**Note:** Check the GCS bucket location in GCP Console and use the same location for all datasets.

---

#### 3. Create Control Tables

---

1. Open [bronze_control_tables.sql](main-pipeline/bigquery/bronze_control_tables.sql).
2. Execute the SQL script in BigQuery.
3. Before execution, update:
   - Project ID
   - Control Dataset name

Example: `vd-learns-hackathon.control_vd_learns`

**Validation:** Verify that all control tables have been created successfully in BigQuery.

---

#### 4. Generate PySpark Script and Config JSON Files

---

Provide the following existing files and source file details:

| Item | Example |
|---|---|
| Source file | `gs://source-vd-learns/text-files/Day0_Interleaved.txt` |
| PySpark script | [bankevaldb_ingestion.py](main-pipeline/pyspark/bankevaldb_ingestion.py) |
| JSON config | [day0_ingestion_config.json](main-pipeline/pyspark/config/day0_ingestion_config.json) |

**Instructions:**

- Provide the source file, existing PySpark script, and JSON config.
- Mention that the Control Tables structure must remain unchanged.
- Request updated PySpark and JSON config files based on your actual GCP configuration.

**Actual Configuration:**

```json
{
  "project_id": "vd-learns-hackathon",
  "source_system": "BankEvalDB",
  "source_file": "gs://source-vd-learns/text-files/Day0_Interleaved.txt",
  "target_dataset": "bronze_vd_learns",
  "control_dataset": "control_vd_learns",
  "batch_id": "DAY0_BASELINE"
}
```

**Validation:** Ensure the generated PySpark script and JSON config use your actual GCP project, GCS bucket, and BigQuery dataset names.

---

#### 5. Upload PySpark Script and Config JSON Files to GCS

---

1. Create a folder in your existing GCS bucket (or use another bucket).
2. Upload both the PySpark script and JSON config file.

**Alternative:** Place both files in Cloud Shell Editor and use the following shell script:

[Editor_to_GCS.sh](main-pipeline/dataproc/Editor_to_GCS.sh)

Before execution, update:

- **Editor Path:** Local path of your PySpark and JSON files in Cloud Shell Editor.
- **GCS Directory:** Destination GCS bucket and folder path.

Run the updated shell script from Google Cloud Shell.

**Validation:** Verify that both files are uploaded successfully to GCS.

---

#### 6. Identify a Running Dataproc Cluster

---

Run the following command in Google Cloud Shell to list running Dataproc clusters in your desired region.

Reference: [find_running_cluster.sh](main-pipeline/dataproc/find_running_cluster.sh)

Update the region as required.

```bash
gcloud dataproc clusters list \
    --region=us-central1 \
    --filter="status.state = RUNNING"
```

**Validation:** Confirm that the desired cluster is in the `RUNNING` state.

---

#### 7. Submit PySpark Code to Dataproc

---

Submit the PySpark script to a running Dataproc cluster.

Reference: [dataproc_run.sh](main-pipeline/dataproc/dataproc_run.sh)

Update the following values in the script:

- Cluster Name
- Config JSON File (GCS path)
- Region
- Project ID

If multiple clusters are running, select any suitable cluster.

**Validation:** Verify successful job submission and check the execution status in Dataproc.

---

#### 8. Validate Bronze Data and Audit Records

---

###### A. Bronze Data Validation

1. Open BigQuery Studio.
2. Navigate to the Bronze Dataset.
3. Verify that all expected Bronze tables have been created.

**1. List all tables in the Bronze Dataset**

```sql
SELECT *
FROM `vd-learns-hackathon.bronze_vd_learns.INFORMATION_SCHEMA.TABLES`;
```

**2. Generate sample-record validation queries for all Bronze tables**

```sql
SELECT
  CONCAT(
    'SELECT * FROM `',
    table_catalog, '.', table_schema, '.', table_name,
    '` LIMIT 5;'
  ) AS query
FROM `vd-learns-hackathon.bronze_vd_learns.INFORMATION_SCHEMA.TABLES`
WHERE table_type = 'BASE TABLE'
ORDER BY table_name;
```

**Execution:**

1. Run the above query.
2. Copy the generated SQL statements from the `query` column.
3. Execute the generated statements to validate sample records from each table.

**Note:** Update the Project ID and Dataset Name according to your GCP configuration.

###### B. Control Tables Validation

Verify that audit records have been inserted into the following Control tables:

| Control Table | Validation |
|---|---|
| Batch Audit | Batch execution details and status |
| Entity Audit | Entity-level ingestion details and record counts |
| Quarantine | Records rejected or quarantined during ingestion |

Reference: [control_validation.sql](main-pipeline/dataproc/profiling/control_validation.sql)

**Final Validation:**

- All expected Bronze tables are created.
- Bronze tables contain the ingested data.
- Batch Audit and Entity Audit contain execution records.
- Quarantine contains rejected records, if any.

---

#### 9. Extract Column Metadata from Bronze Tables

---

Run the following SQL in BigQuery to extract column names, data types, and nullability information for all Bronze tables.

```sql
SELECT
    table_name,
    column_name,
    ordinal_position,
    data_type,
    is_nullable
FROM `vd-learns-hackathon.bronze_vd_learns.INFORMATION_SCHEMA.COLUMNS`
ORDER BY
    table_name,
    ordinal_position;
```

**Instructions:**

1. Update the Project ID and Dataset Name.
2. Execute the query in BigQuery.
3. Share the extracted metadata with ChatGPT to generate data validation scripts.

---

#### 10. Generate Bronze Data Validation Scripts

---

Request ChatGPT to generate the following validation scripts using the Bronze table metadata extracted in Step 9.

**1. Record Count Validation**

Validate record counts across Bronze tables.

Reference: [bronze_counts_validation.sql](main-pipeline/dataproc/profiling/bronze_counts_validation.sql)

**2. Duplicate Check**

Identify duplicate records based on appropriate business keys.

Reference: [bronze_duplicate_check.sql](main-pipeline/dataproc/profiling/bronze_duplicate_check.sql)

**3. NULL Validation**

Identify NULL values in columns where they are not expected.

Reference: [bronze_nulls_validation.sql](main-pipeline/dataproc/profiling/bronze_nulls_validation.sql)

**Execution:**

1. Execute the generated SQL scripts in BigQuery.
2. Review the results and validate Bronze data.
3. Save the generated scripts for future reference.

**Note:** Keep these scripts reusable for future batches and troubleshooting.
