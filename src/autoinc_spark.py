"""
autoinc_spark.py

Spark Mini Project: Automobile post-sales report (Redesign)

Goal: Count total number of accident incidents per vehicle make and year.
"""

from __future__ import annotations

import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Ensure project root is on PYTHONPATH so `utils` imports work
SRC_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SRC_DIR.parent
sys.path.insert(0, str(PROJECT_ROOT))

from utils.logger_config import get_logger  

def build_spark(app_name: str = "spark_post_sales_report") -> SparkSession:
    spark = SparkSession.builder.appName(app_name).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # --- Windows-safe Hadoop/Spark write settings ---
    spark.conf.set("spark.hadoop.io.native.lib.available", "false")

    # Use a safer output committer algorithm
    spark.conf.set("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")

    # Avoid permission checks that trigger NativeIO$Windows.access0
    spark.conf.set("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.LocalFileSystem")
    spark.conf.set("spark.hadoop.fs.AbstractFileSystem.file.impl", "org.apache.hadoop.fs.local.LocalFs")

    return spark

def main() -> int:
    log = get_logger("autoinc")

    # ---------------- paths ----------------
    input_path = PROJECT_ROOT / "data" / "data.csv"
    output_dir = PROJECT_ROOT / "output" / "accidents_by_make_year"

    log.info("Starting Spark post-sales report job")
    log.info(f"Project root : {PROJECT_ROOT}")
    log.info(f"Input file   : {input_path}")
    log.info(f"Output dir   : {output_dir}")

    if not input_path.exists():
        log.error(f"Input CSV not found at {input_path}")
        return 1

    spark = build_spark()

    try:
        log.info(f"Spark version: {spark.version}")

        # Step 1: Read input CSV
        df = (
            spark.read
            .option("header", "false")
            .csv(str(input_path))
            .toDF(
                "incident_id",
                "incident_type",
                "vin_number",
                "make",
                "model",
                "year",
                "incident_date",
                "description",
            )
        )

        row_count = df.count()
        log.info(f"Loaded incidents CSV with {row_count} rows")

        log.info("Input schema:\n" + df._jdf.schema().treeString())

        preview_rows = df.limit(5).collect()
        header = " | ".join(df.columns)
        lines = [header]
        for r in preview_rows:
            lines.append(" | ".join("" if r[c] is None else str(r[c]) for c in df.columns))
        log.info("Input preview (first 5 rows):\n" + "\n".join(lines))

        # Step 2: Split initial sales (I) and accidents (A)
        sales_df = (
            df.filter(F.col("incident_type") == "I")
            .select("vin_number", "make", "year")
            .dropDuplicates(["vin_number"])
        )

        accidents_df = (
            df.filter(F.col("incident_type") == "A")
            .select("vin_number")
        )

        log.info(f"Initial sale (I) rows: {sales_df.count()}")
        log.info(f"Accident (A) rows:     {accidents_df.count()}")

        # Step 3: Join accidents -> sales to attach make/year
        accidents_enriched = accidents_df.join(sales_df, on="vin_number", how="inner")
        log.info(f"Enriched accident rows (after join): {accidents_enriched.count()}")

        # Step 4: Group by make/year and count accidents
        accidents_counts = (
            accidents_enriched
            .groupBy("make", "year")
            .count()
            .withColumnRenamed("count", "accident_count")
        )

        # Quick verification
        results_preview = accidents_counts.orderBy(F.desc("accident_count")).collect()
        if results_preview:
            lines = ["make | year | accident_count"]
            for r in results_preview:
                lines.append(f"{r['make']} | {r['year']} | {r['accident_count']}")
            log.info("Accident counts preview:\n" + "\n".join(lines))
        else:
            log.info("Accident counts preview: <empty>")

        # Step 5: Format output as "Make-Year,Count" and write (Windows-safe fallback)
        final_df = (
            accidents_counts
            .withColumn("make_year", F.concat_ws("-", F.col("make"), F.col("year")))
            .select("make_year", "accident_count")
        )

        output_file = PROJECT_ROOT / "output" / "accidents_by_make_year.csv"
        output_file.parent.mkdir(parents=True, exist_ok=True)

        rows = final_df.collect()  
        with open(output_file, "w", encoding="utf-8", newline="") as f:
            for r in rows:
                f.write(f"{r['make_year']},{r['accident_count']}\n")

        log.info("Job completed successfully. Wrote output to: " + str(output_dir))

    except Exception:
        log.exception("Spark job failed")
        return 2

    finally:
        try:
            spark.stop()
            log.info("SparkSession stopped")
        except Exception:
            log.exception("Error stopping SparkSession")


if __name__ == "__main__":
    raise SystemExit(main())
