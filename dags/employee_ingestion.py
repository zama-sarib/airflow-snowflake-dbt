
from datetime import datetime, timedelta
from pathlib import Path
import hashlib
import shutil

import yaml

from airflow.sdk import DAG, task, get_current_context
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook


# --------------------------------------------------
# 1. Constants
# --------------------------------------------------

CONFIG_PATH = Path(__file__).parent / "config" / "environments.yaml"

RAW_TABLE = "EMP_RAW"
MANIFEST_TABLE = "INGESTION_MANIFEST"


# --------------------------------------------------
# 2. Logging helper
# --------------------------------------------------

def log(message, level="INFO"):

    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    print(
        f"[{timestamp}] [{level}] {message}",
        flush=True
    )


# --------------------------------------------------
# 3. Environment configuration
# --------------------------------------------------

with open(CONFIG_PATH, "r") as file:
    ENVIRONMENTS = yaml.safe_load(file)["environments"]


def get_environment_config(env):

    if not env:
        raise ValueError("Environment parameter 'env' is mandatory.")

    env = env.lower()

    if env not in ENVIRONMENTS:
        raise ValueError(f"Unsupported environment: {env}")

    return env, ENVIRONMENTS[env]


def get_run_environment():

    context = get_current_context()
    dag_config = context["dag_run"].conf or {}

    return get_environment_config(dag_config.get("env"))


def get_snowflake_objects(config):

    database = config["database"]
    schema = config["schema"]

    stage = f"{database}.{schema}.{config['stage']}"
    raw_table = f"{database}.{schema}.{RAW_TABLE}"
    manifest_table = f"{database}.{schema}.{MANIFEST_TABLE}"

    return stage, raw_table, manifest_table


def get_file_hash(file_path):

    sha256 = hashlib.sha256()

    with open(file_path, "rb") as file:

        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def update_manifest(
    cursor,
    manifest_table,
    file_id,
    status,
    stage_file=None,
    rows_loaded=None,
    error_message=None
):

    sql = f"""
        UPDATE {manifest_table}
        SET
            STATUS = %s,
            STAGE_FILE = COALESCE(%s, STAGE_FILE),
            ROWS_LOADED = COALESCE(%s, ROWS_LOADED),
            ERROR_MESSAGE = %s,
            UPDATED_AT = CURRENT_TIMESTAMP()
        WHERE FILE_ID = %s
    """

    cursor.execute(
        sql,
        (
            status,
            stage_file,
            rows_loaded,
            error_message,
            file_id
        )
    )

    log(
        f"[MANIFEST] FILE_ID={file_id} | "
        f"New status={status}"
    )


def get_manifest_record(cursor, manifest_table, file_id):

    cursor.execute(
        f"""
            SELECT STATUS, STAGE_FILE
            FROM {manifest_table}
            WHERE FILE_ID = %s
        """,
        (file_id,)
    )

    return cursor.fetchone()


# --------------------------------------------------
# 4. File detection
# --------------------------------------------------

def check_for_csv(env):

    _, config = get_environment_config(env)

    landing_folder = Path(config["landing_zone"])

    if not landing_folder.exists():
        return False

    return any(landing_folder.glob("*.csv"))


# --------------------------------------------------
# 5. DAG
# --------------------------------------------------

with DAG(
    dag_id="employee_ingestion",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["employee", "snowflake", "ingestion", "manifest"],
) as dag:

    # --------------------------------------------------
    # Task 1: Wait for CSV files
    # --------------------------------------------------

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

    # --------------------------------------------------
    # Task 2: Register files in manifest
    # --------------------------------------------------

    @task(
        retries=2,
        retry_delay=timedelta(minutes=2)
    )
    def register_files():

        env, config = get_run_environment()

        context = get_current_context()
        run_id = context["run_id"]

        landing_folder = Path(config["landing_zone"])

        files = sorted(landing_folder.glob("*.csv"))

        log("=" * 70)
        log("[REGISTER] Starting file registration")
        log(f"[REGISTER] Environment: {env.upper()}")
        log(f"[REGISTER] DAG Run ID: {run_id}")
        log(f"[REGISTER] Landing folder: {landing_folder}")
        log(f"[REGISTER] Files discovered: {len(files)}")

        if not files:
            raise FileNotFoundError(
                f"No CSV files found in {landing_folder}"
            )

        _, _, manifest_table = get_snowflake_objects(config)

        log(f"[REGISTER] Manifest table: {manifest_table}")

        hook = SnowflakeHook(
            snowflake_conn_id=config["connection"]
        )

        conn = hook.get_conn()

        registered_files = []

        try:

            with conn.cursor() as cursor:

                for index, file_path in enumerate(files, start=1):

                    log("-" * 60)
                    log(
                        f"[REGISTER] Processing file "
                        f"{index}/{len(files)}: {file_path.name}"
                    )

                    file_size = file_path.stat().st_size
                    file_hash = get_file_hash(file_path)

                    file_id = hashlib.sha256(
                        f"{file_path.name}:{file_hash}".encode()
                    ).hexdigest()

                    log(f"[REGISTER] File size: {file_size:,} bytes")
                    log(f"[REGISTER] SHA256: {file_hash}")
                    log(f"[REGISTER] FILE_ID: {file_id}")

                    merge_sql = f"""
                        MERGE INTO {manifest_table} target
                        USING (
                            SELECT
                                %s AS FILE_ID,
                                %s AS FILE_NAME,
                                %s AS FILE_HASH
                        ) source
                        ON target.FILE_ID = source.FILE_ID

                        WHEN MATCHED THEN UPDATE SET
                            UPDATED_AT = CURRENT_TIMESTAMP()

                        WHEN NOT MATCHED THEN INSERT (
                            FILE_ID,
                            FILE_NAME,
                            FILE_HASH,
                            STATUS,
                            CREATED_AT,
                            UPDATED_AT
                        )
                        VALUES (
                            source.FILE_ID,
                            source.FILE_NAME,
                            source.FILE_HASH,
                            'PENDING',
                            CURRENT_TIMESTAMP(),
                            CURRENT_TIMESTAMP()
                        )
                    """

                    cursor.execute(
                        merge_sql,
                        (
                            file_id,
                            file_path.name,
                            file_hash
                        )
                    )

                    registered_files.append({
                        "file_id": file_id,
                        "file_name": file_path.name,
                        "file_hash": file_hash,
                        "local_file": str(file_path)
                    })

                    log(
                        f"[REGISTER] Successfully registered: "
                        f"{file_path.name}"
                    )

        except Exception as exc:

            log(
                f"[ERROR] File registration failed: {exc}",
                "ERROR"
            )

            raise

        finally:
            conn.close()

        log("=" * 70)
        log(f"[REGISTER] Environment: {env.upper()}")
        log(f"[REGISTER] Total registered files: {len(registered_files)}")
        log("[REGISTER] Registration completed successfully")

        return registered_files

    # --------------------------------------------------
    # Task 3: Upload eligible files to Snowflake stage
    # --------------------------------------------------

    @task(
        retries=2,
        retry_delay=timedelta(minutes=2)
    )
    def upload_to_snowflake_stage(registered_files):

        env, config = get_run_environment()

        context = get_current_context()
        run_id = context["run_id"]
        try_number = context["ti"].try_number

        log("=" * 70)
        log("[UPLOAD] Starting Snowflake stage upload")
        log(f"[UPLOAD] Environment: {env.upper()}")
        log(f"[UPLOAD] DAG Run ID: {run_id}")
        log(f"[UPLOAD] Attempt: {try_number}")
        log(f"[UPLOAD] Files received: {len(registered_files)}")

        if not registered_files:
            raise ValueError("No registered files received.")

        stage, _, manifest_table = get_snowflake_objects(config)

        log(f"[UPLOAD] Snowflake stage: {stage}")
        log(f"[UPLOAD] Manifest table: {manifest_table}")

        hook = SnowflakeHook(
            snowflake_conn_id=config["connection"]
        )

        conn = hook.get_conn()

        uploaded_count = 0
        skipped_count = 0

        try:

            with conn.cursor() as cursor:

                for index, item in enumerate(registered_files, start=1):

                    file_id = item["file_id"]
                    file_path = Path(item["local_file"])

                    log("-" * 60)
                    log(
                        f"[UPLOAD] File {index}/{len(registered_files)}: "
                        f"{item['file_name']}"
                    )
                    log(f"[UPLOAD] FILE_ID: {file_id}")

                    state = get_manifest_record(
                        cursor,
                        manifest_table,
                        file_id
                    )

                    if not state:
                        raise RuntimeError(
                            f"Manifest record not found: {file_id}"
                        )

                    status, existing_stage_file = state

                    log(f"[UPLOAD] Current manifest status: {status}")
                    log(f"[UPLOAD] Existing stage file: {existing_stage_file}")

                    if status in ("UPLOADED", "LOADED"):

                        log(
                            f"[UPLOAD] SKIPPED: {item['file_name']} "
                            f"| Already {status}"
                        )

                        skipped_count += 1
                        continue

                    if status == "FAILED" and existing_stage_file:

                        log(
                            f"[UPLOAD] Reusing existing staged file: "
                            f"{existing_stage_file}"
                        )

                        update_manifest(
                            cursor,
                            manifest_table,
                            file_id,
                            "UPLOADED"
                        )

                        uploaded_count += 1
                        continue

                    if not file_path.exists():
                        raise FileNotFoundError(
                            f"Local file not found: {file_path}"
                        )

                    file_size = file_path.stat().st_size

                    log(f"[UPLOAD] Local file: {file_path}")
                    log(f"[UPLOAD] File size: {file_size:,} bytes")

                    update_manifest(
                        cursor,
                        manifest_table,
                        file_id,
                        "UPLOADING",
                        error_message=None
                    )

                    stage_path = f"{stage}/{file_id}/"

                    log(f"[UPLOAD] Destination: @{stage_path}")

                    file_uri = file_path.resolve().as_uri()
                    file_uri = file_uri.replace("'", "''")

                    put_sql = f"""
                        PUT '{file_uri}'
                        @{stage}/{file_id}/
                        AUTO_COMPRESS = TRUE
                        OVERWRITE = TRUE
                    """

                    try:

                        log(
                            f"[UPLOAD] Executing PUT for "
                            f"{item['file_name']}"
                        )

                        cursor.execute(put_sql)

                        results = cursor.fetchall()

                        log(f"[UPLOAD] PUT result count: {len(results)}")

                        if not results:
                            raise RuntimeError(
                                f"No PUT result for {file_path.name}"
                            )

                        if len(results) != 1:
                            raise RuntimeError(
                                f"Expected one PUT result for "
                                f"{file_path.name}, received {len(results)}"
                            )

                        row = results[0]

                        log(f"[UPLOAD] Raw PUT result: {row}")

                        put_status = str(row[6]).upper()

                        log(f"[UPLOAD] Snowflake PUT status: {put_status}")

                        if put_status not in ("UPLOADED", "OVERWROTE"):
                            raise RuntimeError(
                                f"PUT unsuccessful for "
                                f"{file_path.name}: {row}"
                            )

                        staged_filename = str(row[1]).lstrip("/")

                        if not staged_filename.startswith(f"{file_id}/"):
                            staged_filename = (
                                f"{file_id}/{staged_filename}"
                            )

                        log(
                            f"[UPLOAD] Staged filename: {staged_filename}"
                        )

                        update_manifest(
                            cursor,
                            manifest_table,
                            file_id,
                            "UPLOADED",
                            stage_file=staged_filename,
                            error_message=None
                        )

                        uploaded_count += 1

                        log(
                            f"[UPLOAD] SUCCESS: {item['file_name']} "
                            f"uploaded successfully"
                        )

                    except Exception as exc:

                        log(
                            f"[ERROR] PUT failed for {item['file_name']}: "
                            f"{exc}",
                            "ERROR"
                        )

                        update_manifest(
                            cursor,
                            manifest_table,
                            file_id,
                            "FAILED",
                            error_message=str(exc)[:5000]
                        )

                        raise

        finally:
            conn.close()

        log("=" * 70)
        log(f"[UPLOAD] Successfully processed: {uploaded_count}")
        log(f"[UPLOAD] Skipped: {skipped_count}")
        log("[UPLOAD] Stage upload task completed")

    # --------------------------------------------------
    # Task 4: Load staged files into RAW
    # --------------------------------------------------

    @task(
        retries=2,
        retry_delay=timedelta(minutes=2)
    )
    def copy_stage_to_raw(registered_files):

        env, config = get_run_environment()

        context = get_current_context()
        run_id = context["run_id"]
        try_number = context["ti"].try_number

        log("=" * 70)
        log("[COPY] Starting stage-to-RAW processing")
        log(f"[COPY] Environment: {env.upper()}")
        log(f"[COPY] DAG Run ID: {run_id}")
        log(f"[COPY] Attempt: {try_number}")
        log(f"[COPY] Files received: {len(registered_files)}")

        stage, raw_table, manifest_table = get_snowflake_objects(config)

        log(f"[COPY] Source stage: {stage}")
        log(f"[COPY] Destination table: {raw_table}")
        log(f"[COPY] Manifest table: {manifest_table}")

        hook = SnowflakeHook(
            snowflake_conn_id=config["connection"]
        )

        conn = hook.get_conn()

        loaded_count = 0
        skipped_count = 0

        try:

            with conn.cursor() as cursor:

                for index, item in enumerate(registered_files, start=1):

                    file_id = item["file_id"]

                    log("-" * 60)
                    log(
                        f"[COPY] File {index}/{len(registered_files)}: "
                        f"{item['file_name']}"
                    )
                    log(f"[COPY] FILE_ID: {file_id}")

                    state = get_manifest_record(
                        cursor,
                        manifest_table,
                        file_id
                    )

                    if not state:
                        raise RuntimeError(
                            f"Manifest record not found: {file_id}"
                        )

                    status, stage_file = state

                    log(f"[COPY] Current manifest status: {status}")
                    log(f"[COPY] Stage filename: {stage_file}")

                    if status == "LOADED":

                        log(
                            f"[COPY] SKIPPED: {item['file_name']} "
                            f"| Already loaded"
                        )

                        skipped_count += 1
                        continue

                    if status == "FAILED" and stage_file:

                        log(
                            f"[COPY] Recovering previously staged file: "
                            f"{stage_file}"
                        )

                    elif status != "UPLOADED":

                        raise RuntimeError(
                            f"File {item['file_name']} "
                            f"is not ready for COPY. Status: {status}"
                        )

                    if not stage_file:
                        raise RuntimeError(
                            f"No stage filename recorded for {file_id}"
                        )

                    update_manifest(
                        cursor,
                        manifest_table,
                        file_id,
                        "LOADING",
                        error_message=None
                    )

                    safe_stage_file = stage_file.replace("'", "''")

                    copy_sql = f"""
                        COPY INTO {raw_table}
                        FROM @{stage}
                        FILES = ('{safe_stage_file}')
                        FILE_FORMAT = (
                            TYPE = CSV
                            SKIP_HEADER = 1
                            FIELD_OPTIONALLY_ENCLOSED_BY = '"'
                            EMPTY_FIELD_AS_NULL = TRUE
                        )
                        ON_ERROR = 'ABORT_STATEMENT'
                    """

                    try:

                        log(f"[COPY] Source file: @{stage}/{stage_file}")
                        log(f"[COPY] Target table: {raw_table}")
                        log("[COPY] Executing COPY INTO")

                        cursor.execute(copy_sql)

                        results = cursor.fetchall()

                        log(f"[COPY] COPY result count: {len(results)}")

                        if not results:
                            raise RuntimeError(
                                f"COPY returned no results for "
                                f"{item['file_name']}"
                            )

                        rows_loaded = 0

                        for row in results:

                            log(f"[COPY] Raw COPY result: {row}")

                            copy_status = str(row[1]).upper()

                            log(f"[COPY] Snowflake COPY status: {copy_status}")

                            if copy_status not in (
                                "LOADED",
                                "LOAD_SKIPPED"
                            ):
                                raise RuntimeError(
                                    f"COPY unsuccessful: {row}"
                                )

                            if len(row) > 3 and row[3] is not None:
                                rows_loaded += int(row[3])

                        update_manifest(
                            cursor,
                            manifest_table,
                            file_id,
                            "LOADED",
                            rows_loaded=rows_loaded,
                            error_message=None
                        )

                        loaded_count += 1

                        log(
                            f"[COPY] SUCCESS: {item['file_name']} "
                            f"| Rows loaded: {rows_loaded}"
                        )

                    except Exception as exc:

                        log(
                            f"[ERROR] COPY failed for "
                            f"{item['file_name']}: {exc}",
                            "ERROR"
                        )

                        update_manifest(
                            cursor,
                            manifest_table,
                            file_id,
                            "FAILED",
                            error_message=str(exc)[:5000]
                        )

                        raise

        finally:
            conn.close()

        # --------------------------------------------------
        # Archive files after successful loading
        # --------------------------------------------------

        log("=" * 70)
        log("[ARCHIVE] Starting local file archival")

        archive_folder = Path(config["archive_folder"])

        log(f"[ARCHIVE] Archive folder: {archive_folder}")

        for item in registered_files:

            file_id = item["file_id"]
            source_path = Path(item["local_file"])

            archive_path = (
                archive_folder / file_id / source_path.name
            )

            log("-" * 60)
            log(f"[ARCHIVE] File: {source_path.name}")
            log(f"[ARCHIVE] FILE_ID: {file_id}")

            if archive_path.exists() and not source_path.exists():

                log(
                    f"[ARCHIVE] Already archived: {archive_path}"
                )

                continue

            if not source_path.exists():
                raise FileNotFoundError(
                    f"Source file not found: {source_path}"
                )

            if archive_path.exists():
                raise FileExistsError(
                    f"Archive file already exists: {archive_path}"
                )

            archive_path.parent.mkdir(
                parents=True,
                exist_ok=True
            )

            shutil.move(
                str(source_path),
                str(archive_path)
            )

            log(f"[ARCHIVE] SUCCESS: {archive_path}")

        log("=" * 70)
        log(f"[COPY] Files successfully loaded: {loaded_count}")
        log(f"[COPY] Files skipped: {skipped_count}")
        log(f"[COPY] Destination: {raw_table}")
        log("[COPY] Stage-to-RAW processing completed successfully")

    # --------------------------------------------------
    # 6. Task dependencies
    # --------------------------------------------------

    registered_task = register_files()

    upload_task = upload_to_snowflake_stage(
        registered_task
    )

    copy_task = copy_stage_to_raw(
        registered_task
    )

    wait_for_file >> registered_task >> upload_task >> copy_task
