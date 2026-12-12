from __future__ import annotations

import pendulum

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

HDFS_DIR = "/user/student/cli_lab"
LOCAL_FILE = "/tmp/cli_test.csv"
HDFS_FILE = f"{HDFS_DIR}/cli_test.csv"

with DAG(
    dag_id="student_cli_lab",
    description="Generate a CSV, upload it to HDFS, and verify the content",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["hdfs", "cli-lab"],
) as dag:

    generate_data = BashOperator(
        task_id="generate_data",
        bash_command=(
            "set -euo pipefail; "
            "printf 'id,status\n1,success\n' > /tmp/cli_test.csv; "
            "echo 'Generated local file:'; cat /tmp/cli_test.csv"
        ),
    )

    create_hdfs_folder = BashOperator(
        task_id="create_hdfs_folder",
        bash_command=(
            "set -euo pipefail; "
            "hdfs dfs -mkdir -p /user/student/cli_lab"
        ),
    )

    upload_data = BashOperator(
        task_id="upload_data",
        bash_command=(
            "set -euo pipefail; "
            "hdfs dfs -put -f /tmp/cli_test.csv "
            "/user/student/cli_lab/cli_test.csv"
        ),
    )

    verify_data = BashOperator(
        task_id="verify_data",
        bash_command=(
            "set -euo pipefail; "
            "hdfs dfs -test -e /user/student/cli_lab/cli_test.csv; "
            "echo 'Verified HDFS file:'; "
            "hdfs dfs -cat /user/student/cli_lab/cli_test.csv"
        ),
    )

    [generate_data, create_hdfs_folder] >> upload_data >> verify_data
