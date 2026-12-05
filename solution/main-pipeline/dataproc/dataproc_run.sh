# Submit Pyspark file (.py) ito running DataProc Cluster to move data from GCS to Bigquery
gcloud dataproc jobs submit pyspark \
  gs://source-vd-learns/pipeline-artifacts/pyspark/bankevaldb_ingestion.py \
  --cluster=spark-learning-cluster \
  --region=us-central1 \
  --project=vd-learns-hackathon \
  -- \
  --config=gs://source-vd-learns/pipeline-artifacts/config/day0_ingestion_config.json
