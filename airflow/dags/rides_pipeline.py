from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from datetime import datetime

COMMON_ENV = {
    "JAVA_HOME": "/usr/lib/jvm/java-11-openjdk-arm64",
    "HADOOP_HOME": "/opt/hadoop",
    "PATH": "/opt/hadoop/bin:/opt/hadoop/sbin:/usr/lib/jvm/java-11-openjdk-arm64/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
}

with DAG(
    dag_id="rides_pipeline",
    start_date=datetime(2026, 9, 1),
    schedule=None,
    catchup=False,
    tags=["big-data", "rides", "assignment1"],
) as dag:

    seatunnel_transform = BashOperator(
        task_id="seatunnel_transform",
        env=COMMON_ENV,
        bash_command="""
        set -e

        # Clean previous Stage 1 output
        hdfs dfs -rm -r -f /rides/clean

        # Recreate clean directory
        hdfs dfs -mkdir -p /rides/clean

        # Run SeaTunnel cleaning job
        cd /home/abhijna/apache-seatunnel-2.3.13

        ./bin/seatunnel.sh \
          --config /home/abhijna/big-data-rides-pipeline/seatunnel/clean_trips.conf \
          -m local
        """,
    )

    mr_avg_speed_by_city = BashOperator(
        task_id="mr_avg_speed_by_city",
        env=COMMON_ENV,
        bash_command="""
        set -e

        # Clean previous output
        hdfs dfs -rm -r -f /rides/mr_avg_speed

        # Run Average Speed MapReduce
        cd /home/abhijna/big-data-rides-pipeline/mapreduce

        hadoop jar avg-speed.jar \
          AvgSpeedByCity \
          /rides/clean \
          /rides/mr_avg_speed
        """,
    )

    mr_avg_fare_per_km_by_city = BashOperator(
        task_id="mr_avg_fare_per_km_by_city",
        env=COMMON_ENV,
        bash_command="""
        set -e

        # Clean previous output
        hdfs dfs -rm -r -f /rides/mr_avg_fare

        # Run Average Fare Per KM MapReduce
        cd /home/abhijna/big-data-rides-pipeline/mapreduce

        hadoop jar avg-fare-per-km.jar \
          AvgFarePerKmByCity \
          /rides/clean \
          /rides/mr_avg_fare
        """,
    )

    route_to_local = BashOperator(
        task_id="route_to_local",
        env=COMMON_ENV,
        bash_command="""
        set -e

        OUTPUT=/home/abhijna/big-data-rides-pipeline/output
        mkdir -p $OUTPUT

        # Remove old output files
        rm -f $OUTPUT/costly.csv $OUTPUT/cheap.csv $OUTPUT/lowtraffic.csv $OUTPUT/hightraffic.csv

        # Download MR outputs from HDFS
        hdfs dfs -cat /rides/mr_avg_speed/part-r-00000 > /tmp/avg_speed_raw.txt
        hdfs dfs -cat /rides/mr_avg_fare/part-r-00000 > /tmp/avg_fare_raw.txt

        # Route using Python
        python3 /home/abhijna/big-data-rides-pipeline/route_results.py

        echo "=== Output files ==="
        cat $OUTPUT/costly.csv
        echo "---"
        cat $OUTPUT/cheap.csv
        echo "---"
        cat $OUTPUT/lowtraffic.csv
        echo "---"
        cat $OUTPUT/hightraffic.csv
        """,
    )

    seatunnel_transform >> mr_avg_speed_by_city >> mr_avg_fare_per_km_by_city >> route_to_local
