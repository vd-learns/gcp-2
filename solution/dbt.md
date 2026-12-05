#### ☁️ Check BigQuery Dataset Regions

Verify that all four datasets are created in the expected region.




      
- ##### Run in Google Cloud Shell

```bash
for dataset in bronze_vd_learns silver_vd_learns gold_vd_learns control_vd_learns; do
  bq show --format=prettyjson "vd-learns-hackathon:$dataset" | grep -E '"(datasetId|location)"'
done
```

> 💡 **Note:** Replace the Project ID and dataset names with your project-specific values.
---
