gcloud storage cp \
  ~/bankevaldb-pipeline/ingestion/pyspark/bankevaldb_ingestion.py \
  gs://source-vd-learns/pipeline-artifacts/pyspark/bankevaldb_ingestion.py

gcloud storage cp \
  ~/bankevaldb-pipeline/ingestion/config/day0_ingestion_config.json \
  gs://source-vd-learns/pipeline-artifacts/config/day0_ingestion_config.json
