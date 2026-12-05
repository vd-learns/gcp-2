import argparse
import json
import logging
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F, types as T

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("BankEvalDBIngestion")


def read_gcs_text(spark, path):
    files = spark.sparkContext.wholeTextFiles(path).take(2)
    if len(files) != 1:
        raise ValueError(f"Expected exactly one GCS file at {path}; found {len(files)}")
    return files[0][1]


def parse_interleaved_file(file_text, config):
    """
    Parse HDR|ENTITY ... FTR|RECORDCOUNT|N blocks.
    Only entities listed in config['entities'] are returned.
    Other entity blocks are parsed/skipped so the input can remain interleaved.
    """
    delimiter = config["parser"].get("delimiter", "|")
    header_prefix = config["parser"].get("header_prefix", "HDR")
    footer_prefix = config["parser"].get("footer_prefix", "FTR")
    footer_label = config["parser"].get("footer_record_count_label", "RECORDCOUNT")
    wanted = set(config["entities"])

    blocks = {}
    entity = None
    headers = None
    rows = []
    pending = None
    expected_count = None
    awaiting_header = False

    def finish_block(line_no):
        nonlocal entity, headers, rows, expected_count, pending
        if entity is None:
            return
        if pending is not None:
            raise ValueError(f"Incomplete record in {entity} before line {line_no}")
        if expected_count is None:
            raise ValueError(f"Missing footer for entity {entity}")
        if len(rows) != expected_count:
            raise ValueError(
                f"Record count mismatch for {entity}: footer={expected_count}, parsed={len(rows)}"
            )
        if entity in wanted:
            if entity in blocks:
                raise ValueError(f"Duplicate entity block found: {entity}")
            blocks[entity] = (headers, rows)
        entity, headers, rows, expected_count, pending = None, None, [], None, None

    for line_no, line in enumerate(file_text.splitlines(), start=1):
        if line.startswith(header_prefix + delimiter):
            finish_block(line_no)
            parts = line.split(delimiter)
            if len(parts) != 2 or not parts[1].strip():
                raise ValueError(f"Invalid entity header at line {line_no}")
            entity = parts[1].strip()
            awaiting_header = True
            continue

        if entity is None:
            if line.strip():
                raise ValueError(f"Unexpected content outside entity block at line {line_no}")
            continue

        if awaiting_header:
            headers = [v.strip() for v in line.split(delimiter)]
            if not headers or len(headers) != len(set(headers)) or any(not h for h in headers):
                raise ValueError(f"Invalid column header for {entity} at line {line_no}")
            if entity in wanted:
                expected = [c["name"] for c in config["entities"][entity]["columns"]]
                if headers != expected:
                    raise ValueError(
                        f"Header mismatch for {entity}. Expected {expected}; found {headers}"
                    )
            awaiting_header = False
            continue

        if line.startswith(footer_prefix + delimiter):
            if pending is not None:
                raise ValueError(f"Incomplete record before footer for {entity}")
            parts = line.split(delimiter)
            if len(parts) != 3 or parts[1] != footer_label:
                raise ValueError(f"Invalid footer at line {line_no}")
            expected_count = int(parts[2])
            finish_block(line_no)
            continue

        if line == "" and pending is None:
            continue

        pending = line if pending is None else pending + "\n" + line
        if pending.count(delimiter) == len(headers) - 1:
            values = [v.strip() for v in pending.split(delimiter)]
            rows.append(values)
            pending = None
        elif pending.count(delimiter) > len(headers) - 1:
            raise ValueError(f"Too many delimiters in {entity} near line {line_no}")

    finish_block(len(file_text.splitlines()) + 1)

    missing = wanted - set(blocks)
    if missing:
        raise ValueError(f"Required entity blocks missing from file: {sorted(missing)}")
    return blocks


def make_dataframe(spark, entity_name, headers, rows, entity_config, config):
    schema = T.StructType(
        [T.StructField(col["name"], T.StringType(), True) for col in entity_config["columns"]]
        + [
            T.StructField("_batch_id", T.StringType(), False),
            T.StructField("_source_file", T.StringType(), False),
            T.StructField("_source_record_number", T.LongType(), False),
            T.StructField("_ingestion_timestamp", T.TimestampType(), False),
            T.StructField("_ingestion_date", T.DateType(), False),
        ]
    )

    now = datetime.now(timezone.utc).replace(tzinfo=None)
    source_file = config["source_file"]
    batch_id = config["batch_id"]
    data = [
        tuple(values + [batch_id, source_file, row_num, now, now.date()])
        for row_num, values in enumerate(rows, start=1)
    ]
    return spark.createDataFrame(data, schema)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="GCS path to the ingestion JSON config")
    args = parser.parse_args()

    spark = SparkSession.builder.appName("BankEvalDB-Simple-Bronze-Ingestion").getOrCreate()
    try:
        config = json.loads(read_gcs_text(spark, args.config))
        required = ["project_id", "source_file", "target_dataset", "batch_id", "entities", "parser"]
        missing = [k for k in required if not config.get(k)]
        if missing:
            raise ValueError(f"Missing config properties: {missing}")

        source_text = read_gcs_text(spark, config["source_file"])
        parsed = parse_interleaved_file(source_text, config)

        for entity_name, entity_config in config["entities"].items():
            headers, rows = parsed[entity_name]
            df = make_dataframe(
                spark, entity_name, headers, rows, entity_config, config
            )
            table_id = (
                f"{config['project_id']}."
                f"{config['target_dataset']}."
                f"{entity_config['target_table']}"
            )
            write_mode = config.get("write_mode", "append")
            (
                df.write.format("bigquery")
                .option("table", table_id)
                .option("writeMethod", "direct")
                .mode(write_mode)
                .save()
            )
            log.info(
                "Loaded entity=%s rows=%d destination=%s mode=%s",
                entity_name, len(rows), table_id, write_mode
            )

        log.info("Ingestion completed successfully. Batch=%s", config["batch_id"])
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
