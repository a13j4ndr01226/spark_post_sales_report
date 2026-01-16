# Spark Mini Project – Post-Sales Accident Report

## Overview

This mini project uses Apache Spark (PySpark) to analyze automobile post-sales data and produce a report of total accident incidents per vehicle make and year.

The dataset contains multiple types of incidents:

I – Initial Sale (contains make & year)

A – Accident (missing make & year)

R – Repair

Because accident records do not include vehicle metadata, the Spark job maps accidents to their corresponding initial sales using the VIN, then aggregates accident counts by make and year.

## Project Structure

spark_post_sales_report/
│
├── data/
│   └── data.csv
│
├── output/
│   └── accidents_by_make_year.csv   # generated after running
│
├── src/
│   ├── autoinc_spark.py              # main Spark application
│   └── run_spark.ps1                 # helper script (optional)
│
├── utils/
│   ├── logger_config.py              # reusable logging setup
│   └── __init__.py
│
└── README.md

## Requirements

Python 3.10+ (tested with Anaconda)

Apache Spark 3.5.1

Java 17

Windows PowerShell (project tested on Windows)

## Required Python package:

pip install pyspark

## How the Spark Job Works (High Level)

- Load the CSV file into a Spark DataFrame

- Separate:

    Initial sales records (incident_type = 'I')

    Accident records (incident_type = 'A')

- Join accident records to initial sales using vin_number

- Group by make and year

- Count accidents per make/year

## How to Run the Project

- Step 1: Open a terminal

    Open VS Code and launch a PowerShell terminal.

    Navigate to the project root:

    cd path\to\spark_post_sales_report

- Step 2: Set Spark → Python environment variables (Windows)

    These lines ensure Spark uses the correct Python executable (important on Windows):

    $env:PYSPARK_PYTHON = (Get-Command python).Source
    $env:PYSPARK_DRIVER_PYTHON = (Get-Command python).Source

- Step 3: Run the Spark job

    Option A — Direct command

    & "$env:CONDA_PREFIX\Scripts\spark-submit.cmd" src/autoinc_spark.py


    Option B — Using the helper script

    .\src\run_spark.ps1


    Either method runs the same Spark job.

## Output Verification

Console & Logs

- During execution you should see log output similar to:

- CSV row count

- Schema

- Accident counts per make/year

Logs are also written to:

- logs/YYYY-MM-DD/autoinc_YYYY-MM-DD.log

### Output File

After successful execution, verify the result:

Get-Content .\output\accidents_by_make_year.csv

## Notes on Windows + Spark

On Windows, Spark’s built-in CSV writer can fail due to Hadoop NativeIO issues (NativeIO$Windows.access0).
To ensure reliability:

All data processing and aggregation is performed in Spark

The final small result set is written using standard Python file I/O

This avoids platform-specific Hadoop limitations while preserving the intent of the Spark exercise.