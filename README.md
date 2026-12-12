# Big Data Rides Analytics Pipeline

A Big Data project using Apache Hadoop, HDFS, MapReduce, Apache SeaTunnel and Apache Airflow.

## Components
- SeaTunnel: CSV cleaning and data routing
- HDFS: Distributed storage
- Hadoop MapReduce: Average speed and fare-per-kilometre calculations
- Airflow: Workflow orchestration
- Python: Result routing

## Requirements
- Java 11
- Hadoop 3.x
- Apache SeaTunnel 2.3.x
- Apache Airflow 3.x

See airflow/dags/ for workflows, mapreduce/ for Java jobs, and seatunnel/ for configurations.
