import argparse
import hashlib
import json
import logging
import re
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("BankEvalDBBronze")

def read_one(spark, path):
    files = spark.sparkContext.wholeTextFiles(path).take(2)
    if len(files) != 1:
        raise ValueError(f"Expected one GCS object at {path}; found {len(files)}")
    return files[0][1]

def validate_config(c):
    if not isinstance(c, dict):
        raise ValueError("Config root must be an object")
    required = ["project_id","source_system","source_file","target_dataset","control_dataset","batch_id",
                "quarantine_table","batch_audit_table","entity_audit_table","parser","bronze","entities"]
    for k in required:
        if k not in c or c[k] in (None, ""):
            raise ValueError(f"Missing config value: {k}")
    project_re = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
    ident_re = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
    if not isinstance(c["project_id"], str) or not project_re.fullmatch(c["project_id"]):
        raise ValueError(f"Invalid GCP project ID: {c['project_id']}")
    for k in ["target_dataset","control_dataset","quarantine_table","batch_audit_table","entity_audit_table"]:
        if not isinstance(c[k], str) or not ident_re.fullmatch(c[k]):
            raise ValueError(f"Invalid BigQuery identifier: {k}")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", str(c["batch_id"])):
        raise ValueError("batch_id may contain only letters, digits, _ and -")
    p = c["parser"]
    if not isinstance(p, dict):
        raise ValueError("parser must be an object")
    for k in ["delimiter","header_prefix","footer_prefix","footer_record_count_label"]:
        if not isinstance(p.get(k), str) or not p[k]:
            raise ValueError(f"Invalid parser.{k}")
    if p.get("multiline_records") is not True or not isinstance(p.get("strict_entity_set"), bool):
        raise ValueError("Invalid parser multiline_records/strict_entity_set")
    b = c["bronze"]
    if not isinstance(b, dict) or b.get("store_source_columns_as") != "STRING" or b.get("write_mode") != "append" or b.get("add_metadata_columns") is not True:
        raise ValueError("Bronze must use STRING source columns, append mode and metadata")
    allowed = {"STRING","INT64","NUMERIC","DATE","TIMESTAMP","BOOL"}
    tables = set()
    if not isinstance(c["entities"], dict) or not c["entities"]:
        raise ValueError("entities must be a non-empty object")
    for entity, spec in c["entities"].items():
        if not ident_re.fullmatch(entity) or not isinstance(spec, dict):
            raise ValueError(f"Invalid entity: {entity}")
        table, pk, cols = spec.get("target_table"), spec.get("primary_key"), spec.get("columns")
        if not isinstance(table, str) or not ident_re.fullmatch(table) or table in tables:
            raise ValueError(f"Invalid/duplicate target table for {entity}")
        tables.add(table)
        if not isinstance(cols, list) or not cols:
            raise ValueError(f"{entity}.columns must be a non-empty list")
        names = []
        for col in cols:
            if not isinstance(col, dict) or not isinstance(col.get("name"), str) or not ident_re.fullmatch(col["name"]) or col.get("logical_type") not in allowed:
                raise ValueError(f"Invalid column definition in {entity}: {col}")
            names.append(col["name"])
        if len(names) != len(set(names)) or pk not in names:
            raise ValueError(f"Duplicate columns or invalid primary key in {entity}")
        req = spec.get("required_columns", [])
        if not isinstance(req, list) or not set(req).issubset(set(names)):
            raise ValueError(f"Invalid required_columns in {entity}")
    required_entities = c.get("required_entities", list(c["entities"].keys()))
    if not isinstance(required_entities, list) or not required_entities:
        raise ValueError("required_entities must be a non-empty list")
    if len(required_entities) != len(set(required_entities)):
        raise ValueError("required_entities contains duplicates")
    if not set(required_entities).issubset(set(c["entities"])):
        raise ValueError("required_entities must be a subset of configured entities")
    log.info(
        "Configuration validated for %d entities; required blocks=%s; Bronze dataset=%s; control dataset=%s",
        len(c["entities"]), required_entities, c["target_dataset"], c["control_dataset"]
    )

def parse_file(text, c):
    d, hp, fp, fl = (c["parser"][k] for k in ("delimiter","header_prefix","footer_prefix","footer_record_count_label"))
    parsed, entity, headers, records, pending = {}, None, None, [], None
    footer, recno, awaiting = None, 0, False

    def finish():
        nonlocal entity, headers, records, footer, recno, pending
        if entity is None: return
        if pending is not None or footer is None or len(records) != footer:
            raise ValueError(f"Incomplete block/count mismatch for {entity}; footer={footer}, parsed={len(records)}")
        if entity in c["entities"]:
            parsed[entity] = {"records": records, "footer_count": footer}
            log.info("Selected entity %s: %d rows", entity, len(records))
        else:
            log.info("Ignored unconfigured entity block %s: %d rows", entity, len(records))
        entity, headers, records, footer, recno, pending = None, None, [], None, 0, None

    for line_no, line in enumerate(text.splitlines(), 1):
        if line.startswith(hp + d):
            if pending is not None: raise ValueError(f"Incomplete record before line {line_no}")
            finish()
            parts = line.split(d)
            if len(parts) != 2 or not parts[1].strip(): raise ValueError(f"Bad HDR at line {line_no}")
            entity = parts[1].strip()
            if entity in parsed: raise ValueError(f"Duplicate entity block: {entity}")
            if entity not in c["entities"] and c["parser"]["strict_entity_set"]:
                raise ValueError(f"Unconfigured entity: {entity}")
            awaiting, headers, records, footer, recno = True, None, [], None, 0
            continue
        if entity is None:
            if line.strip(): raise ValueError(f"Content outside entity block at line {line_no}")
            continue
        if awaiting:
            headers = [x.strip() for x in line.split(d)]
            if not headers or any(not x for x in headers) or len(headers) != len(set(headers)):
                raise ValueError(f"Empty/duplicate header for {entity}")
            if entity in c["entities"]:
                expected = [x["name"] for x in c["entities"][entity]["columns"]]
                if headers != expected: raise ValueError(f"Header mismatch {entity}: {headers}")
            awaiting = False
            continue
        if line.startswith(fp + d):
            if pending is not None: raise ValueError(f"Incomplete record before footer for {entity}")
            parts = line.split(d)
            if len(parts) != 3 or parts[1] != fl: raise ValueError(f"Bad footer at line {line_no}")
            try: footer = int(parts[2])
            except ValueError as e: raise ValueError(f"Non-integer footer at line {line_no}") from e
            if footer < 0: raise ValueError(f"Negative footer for {entity}")
            finish()
            continue
        if line == "" and pending is None: continue
        pending = line if pending is None else pending + "\n" + line
        n = pending.count(d)
        expected_n = len(headers) - 1
        if n == expected_n:
            values = pending.split(d)
            recno += 1
            records.append({"values":[x.strip() for x in values],"record_number":recno})
            pending = None
        elif n > expected_n:
            raise ValueError(f"Too many delimiters in {entity} near line {line_no}")
    if pending is not None: raise ValueError("File ended with incomplete record")
    finish()
    expected_entities = set(c.get("required_entities", list(c["entities"].keys())))
    missing = expected_entities - set(parsed)
    if missing:
        raise ValueError(f"Missing required entity blocks: {sorted(missing)}")
    return parsed

def make_df(spark, data, spec, c, fingerprint, ingested):
    names = [x["name"] for x in spec["columns"]]
    schema = T.StructType([T.StructField(n,T.StringType(),True) for n in names] +
                          [T.StructField("_source_record_number",T.LongType(),False)])
    rows = [tuple(r["values"] + [r["record_number"]]) for r in data["records"]]
    df = spark.createDataFrame(rows, schema)
    return (df.withColumn("_source_system",F.lit(c["source_system"]))
              .withColumn("_batch_id",F.lit(c["batch_id"]))
              .withColumn("_source_file",F.lit(c["source_file"]))
              .withColumn("_source_file_fingerprint",F.lit(fingerprint))
              .withColumn("_ingestion_timestamp",F.lit(ingested).cast("timestamp"))
              .withColumn("_ingestion_date",F.to_date(F.lit(ingested).cast("timestamp"))))

def write_bq(df, c, table, dataset_key="target_dataset"):
    """Append a dataframe to the configured Bronze or control dataset."""
    dataset = c[dataset_key]
    target = f'{c["project_id"]}.{dataset}.{table}'
    (df.write.format("bigquery").option("table",target).option("writeMethod","direct").mode("append").save())

def audit_statuses(spark,c):
    target = f'{c["project_id"]}.{c["control_dataset"]}.{c["batch_audit_table"]}'
    try:
        df = spark.read.format("bigquery").option("table",target).load()
        return [r["status"] for r in df.filter(F.col("batch_id")==c["batch_id"]).select("status").collect()]
    except Exception as e:
        raise RuntimeError(f"Cannot read {target}; run setup SQL and verify BigQuery IAM first") from e

def append_batch_audit(spark,c,fingerprint,status,start,end,source,valid,quarantined,message=None):
    schema = T.StructType([
        T.StructField("batch_id",T.StringType(),False),T.StructField("source_system",T.StringType()),
        T.StructField("source_file",T.StringType()),T.StructField("source_file_fingerprint",T.StringType()),
        T.StructField("status",T.StringType()),T.StructField("started_at",T.TimestampType()),
        T.StructField("ended_at",T.TimestampType()),T.StructField("source_record_count",T.LongType()),
        T.StructField("appended_record_count",T.LongType()),T.StructField("quarantined_record_count",T.LongType()),
        T.StructField("message",T.StringType())])
    row=[(c["batch_id"],c["source_system"],c["source_file"],fingerprint,status,start,end,source,valid,quarantined,message)]
    write_bq(spark.createDataFrame(row,schema),c,c["batch_audit_table"],dataset_key="control_dataset")

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--config",required=True)
    ap.add_argument("--confirm-retry-after-cleanup",action="store_true")
    args=ap.parse_args()
    spark=SparkSession.builder.appName("BankEvalDB-Bronze-Append").getOrCreate()
    start=datetime.now(timezone.utc).replace(tzinfo=None)
    c=fingerprint=None
    batch_started=False
    try:
        c=json.loads(read_one(spark,args.config)); validate_config(c)
        source=read_one(spark,c["source_file"])
        fingerprint=hashlib.sha256(source.encode("utf-8")).hexdigest()
        parsed=parse_file(source,c)
        statuses=audit_statuses(spark,c)
        if "SUCCEEDED" in statuses:
            log.info("Batch %s already succeeded; skipping",c["batch_id"]); return
        if statuses and not args.confirm_retry_after_cleanup:
            raise RuntimeError(f"Prior status {statuses} for {c['batch_id']}. Inspect and clean partial rows before explicit retry.")
        batch_started=True
        source_total=sum(x["footer_count"] for x in parsed.values())
        append_batch_audit(spark,c,fingerprint,"STARTED",start,None,source_total,0,0)
        raw_frames=[]; entity_rows=[]
        ingested=start
        for name,spec in c["entities"].items():
            raw=make_df(spark,parsed[name],spec,c,fingerprint,ingested)
            source_count=parsed[name]["footer_count"]
            actual_count=raw.count()
            if actual_count != source_count:
                raise RuntimeError(
                    f"Raw reconciliation mismatch {name}: footer={source_count}, dataframe={actual_count}"
                )
            if actual_count:
                raw_frames.append((raw,spec["target_table"]))
            # Bronze does not apply business DQ or quarantine rows. Those checks belong in Silver.
            entity_rows.append((c["batch_id"],name,source_count,actual_count,0,fingerprint,ingested))
        # Append only after full-file parsing and all entity counts reconcile.
        # Separate BigQuery table writes are not a single atomic transaction.
        for frame,table in raw_frames:
            write_bq(frame,c,table)
        entity_schema=T.StructType([
            T.StructField("batch_id",T.StringType(),False),T.StructField("entity_name",T.StringType(),False),
            T.StructField("source_count",T.LongType()),T.StructField("appended_count",T.LongType()),
            T.StructField("quarantined_count",T.LongType()),T.StructField("source_file_fingerprint",T.StringType()),
            T.StructField("ingestion_timestamp",T.TimestampType())])
        write_bq(spark.createDataFrame(entity_rows,entity_schema),c,c["entity_audit_table"],dataset_key="control_dataset")
        appended_total=sum(x[3] for x in entity_rows); q_total=0
        append_batch_audit(spark,c,fingerprint,"SUCCEEDED",start,datetime.now(timezone.utc).replace(tzinfo=None),source_total,appended_total,q_total)
        log.info("SUCCESS batch=%s source=%d appended=%d SHA256=%s",c["batch_id"],source_total,appended_total,fingerprint)
    except Exception as e:
        log.exception("Ingestion failed")
        if c is not None and fingerprint is not None and batch_started:
            try: append_batch_audit(spark,c,fingerprint,"FAILED",start,datetime.now(timezone.utc).replace(tzinfo=None),None,None,None,str(e)[:4000])
            except Exception: log.exception("Could not record FAILED status")
        raise
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
