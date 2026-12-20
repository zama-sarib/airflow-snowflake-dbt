from datetime import datetime
from pathlib import Path
import shutil

import yaml

from airflow.sdk import DAG, task, get_current_context
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


# --------------------------------------------------
# 1. Load environment configuration
# --------------------------------------------------

CONFIG_PATH = Path(__file__).parent / "config" / "environments.yaml"

with open(CONFIG_PATH, "r") as file:
    ENVIRONMENTS = yaml.safe_load(file)["environments"]


def get_environment_config(env):

    if not env:
        raise ValueError("Environment parameter 'env' is mandatory.")

    env = env.lower()

    if env not in ENVIRONMENTS:
        raise ValueError(f"Unsupported environment: {env}")

    return env, ENVIRONMENTS[env]


# --------------------------------------------------
# 2. File detection function
# --------------------------------------------------

def check_for_csv(env):

    _, config = get_environment_config(env)

    landing_folder = Path(config["landing_folder"])

    if not landing_folder.exists():
        return False

    files = list(landing_folder.glob("*.csv"))

    return len(files) > 0


# --------------------------------------------------
# 3. Define DAG
# --------------------------------------------------

with DAG(
    dag_id="employee_ingestion",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["employee", "snowflake", "ingestion"],
) as dag:

    # ----------------------------------------------
    # Task 1: Wait for CSV file
    # ----------------------------------------------

    wait_for_file = PythonSensor(
        task_id="wait_for_csv_file",
        python_callable=check_for_csv,
        op_kwargs={
            "env": "{{ dag_run.conf.get('env', '') }}"
        },
        poke_interval=30,
        timeout=3600,
        mode="reschedule",
    )

    # ----------------------------------------------
    # Task 2: Upload CSV files to Snowflake stage
    # ----------------------------------------------

    @task
    def upload_to_snowflake_stage():

        context = get_current_context()

        dag_config = context["dag_run"].conf or {}

        env, config = get_environment_config(
            dag_config.get("env")
        )

        landing_folder = Path(config["landing_folder"])
        archive_folder = Path(config["archive_folder"])

        archive_folder.mkdir(parents=True, exist_ok=True)

        # Find CSV files
        files = sorted(landing_folder.glob("*.csv"))

        if not files:
            raise FileNotFoundError(
                f"No CSV files found in {landing_folder}"
            )

        # Snowflake connection
        hook = SnowflakeHook(
            snowflake_conn_id=config["snowflake_conn_id"]
        )

        conn = hook.get_conn()

        stage = (
            f"{config['database']}."
            f"{config['schema']}."
            f"{config['stage']}"
        )

        try:
            with conn.cursor() as cursor:

                for file_path in files:

                    if not file_path.is_file():
                        continue

                    # Convert local path to file URI
                    file_uri = file_path.resolve().as_uri()

                    # Upload to Snowflake internal stage
                    put_sql = f"""
                        PUT {file_uri}
                        @{stage}
                        AUTO_COMPRESS = TRUE
                        OVERWRITE = FALSE
                    """

                    print(
                        f"Environment: {env.upper()}"
                    )
                    print(
                        f"Uploading: {file_path.name}"
                    )
                    print(
                        f"Destination: @{stage}"
                    )

                    cursor.execute(put_sql)

                    result = cursor.fetchall()

                    for row in result:
                        print(f"PUT result: {row}")

                    # Archive only after successful PUT
                    archive_path = archive_folder / file_path.name

                    if archive_path.exists():
                        raise FileExistsError(
                            f"Archive file already exists: {archive_path}"
                        )

                    shutil.move(
                        str(file_path),
                        str(archive_path)
                    )

                    print(
                        f"Archived: {archive_path}"
                    )

        finally:
            conn.close()

    # ----------------------------------------------
    # Task dependencies
    # ----------------------------------------------

    upload_task = upload_to_snowflake_stage()

    wait_for_file >> upload_task