
import os
import re
import sys
from io import StringIO
from pathlib import Path

import yaml
import snowflake.connector
from jinja2 import Environment
from snowflake.connector.util_text import split_statements


# ==================================================
# PATH CONFIGURATION
# ==================================================

ROOT = Path(__file__).resolve().parent.parent

CONFIG_FILE = ROOT / "dags" / "config" / "environments.yaml"
SQL_DIR = ROOT / "snowflake" / "deployment"


# ==================================================
# VALIDATE SNOWFLAKE IDENTIFIERS
# ==================================================

def validate_identifier(value):

    if not isinstance(value, str):
        raise ValueError(f"Invalid Snowflake identifier: {value}")

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Invalid Snowflake identifier: {value}")

    return value


# ==================================================
# DEPLOYMENT FUNCTION
# ==================================================

def deploy(environment):

    conn = None
    current_file = "Not started"
    current_statement = 0
    total_statements = 0

    try:

        print("\n" + "=" * 65)
        print(f"STARTING SNOWFLAKE DEPLOYMENT: {environment.upper()}")
        print("=" * 65)

        # ------------------------------------------
        # LOAD ENVIRONMENT CONFIGURATION
        # ------------------------------------------

        print("\n[CONFIG] Loading environment configuration...")

        if not CONFIG_FILE.exists():
            raise FileNotFoundError(
                f"Configuration file not found: {CONFIG_FILE}"
            )

        with open(CONFIG_FILE, "r", encoding="utf-8") as file:
            environments = yaml.safe_load(file)["environments"]

        if environment not in environments:
            raise ValueError(f"Unknown environment: {environment}")

        config = environments[environment]

        database = validate_identifier(config["database"])
        schema = validate_identifier(config["schema"])
        stage = validate_identifier(config["stage"])

        print(f"[CONFIG] Environment : {environment.upper()}")
        print(f"[CONFIG] Database    : {database}")
        print(f"[CONFIG] Schema      : {schema}")
        print(f"[CONFIG] Stage       : {stage}")

        # ------------------------------------------
        # VALIDATE SQL DIRECTORY
        # ------------------------------------------

        print("\n[FILES] Checking deployment SQL files...")

        if not SQL_DIR.exists():
            raise FileNotFoundError(
                f"SQL directory not found: {SQL_DIR}"
            )

        sql_files = sorted(SQL_DIR.glob("*.sql"))

        if not sql_files:
            raise FileNotFoundError(
                f"No SQL files found in: {SQL_DIR}"
            )

        print(f"[FILES] Found {len(sql_files)} SQL file(s).")

        for sql_file in sql_files:
            print(f"[FILES] - {sql_file.name}")

        # ------------------------------------------
        # VALIDATE CREDENTIALS
        # ------------------------------------------

        required_variables = [
            "SNOWFLAKE_ACCOUNT",
            "SNOWFLAKE_USER",
            "SNOWFLAKE_PASSWORD",
            "SNOWFLAKE_WAREHOUSE",
            "SNOWFLAKE_ROLE",
        ]

        missing_variables = [
            variable
            for variable in required_variables
            if not os.environ.get(variable)
        ]

        if missing_variables:
            raise EnvironmentError(
                "Missing GitHub Secrets: "
                + ", ".join(missing_variables)
            )

        # ------------------------------------------
        # CONNECT TO SNOWFLAKE
        # ------------------------------------------

        print("\n[CONNECTION] Connecting to Snowflake...")

        print(f"[CONNECTION] Account   : {os.environ['SNOWFLAKE_ACCOUNT']}")
        print(f"[CONNECTION] User      : {os.environ['SNOWFLAKE_USER']}")
        print(f"[CONNECTION] Warehouse : {os.environ['SNOWFLAKE_WAREHOUSE']}")
        print(f"[CONNECTION] Role      : {os.environ['SNOWFLAKE_ROLE']}")

        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
            role=os.environ["SNOWFLAKE_ROLE"],
            database=database,
            schema=schema,
            enable_server_session_keep_alive_auto_detection=True,
        )

        print("[CONNECTION] Snowflake connection successful.")

        # ------------------------------------------
        # JINJA TEMPLATE CONFIGURATION
        # ------------------------------------------

        template_env = Environment(autoescape=False)

        # ------------------------------------------
        # EXECUTE SQL FILES
        # ------------------------------------------

        with conn.cursor() as cursor:

            for sql_file in sql_files:

                current_file = sql_file.name
                current_statement = 0

                print("\n" + "-" * 65)
                print(f"[DEPLOY] Processing file: {current_file}")
                print("-" * 65)

                # Read SQL file
                sql_template = sql_file.read_text(encoding="utf-8")

                if not sql_template.strip():
                    print(f"[SKIP] {current_file} is empty.")
                    continue

                # Render Jinja variables
                sql = template_env.from_string(sql_template).render(
                    database=database,
                    schema=schema,
                    stage=stage,
                )

                # Split multiple SQL statements.
                # StringIO provides the file-like object required
                # by the installed Snowflake Connector version.
                statements = split_statements(StringIO(sql))

                for statement, _ in statements:

                    statement = statement.strip()

                    if not statement:
                        continue

                    current_statement += 1
                    total_statements += 1

                    print(
                        f"[SQL] {current_file} | "
                        f"Executing statement #{current_statement}"
                    )

                    cursor.execute(statement)

                    print(
                        f"[SQL] {current_file} | "
                        f"Statement #{current_statement} executed successfully."
                    )

                print(
                    f"[SUCCESS] {current_file} deployed successfully. "
                    f"Statements executed: {current_statement}"
                )

        # ------------------------------------------
        # DEPLOYMENT SUMMARY
        # ------------------------------------------

        print("\n" + "=" * 65)
        print("SNOWFLAKE DEPLOYMENT COMPLETED SUCCESSFULLY")
        print("=" * 65)

        print(f"Environment        : {environment.upper()}")
        print(f"SQL files deployed : {len(sql_files)}")
        print(f"Statements executed: {total_statements}")

        print("=" * 65)

    except Exception as error:

        print("\n" + "=" * 65)
        print("SNOWFLAKE DEPLOYMENT FAILED")
        print("=" * 65)

        print(f"Environment : {environment.upper()}")
        print(f"SQL file    : {current_file}")

        if current_statement:
            print(f"Statement   : #{current_statement}")

        print(f"Error       : {error}")

        print("=" * 65)

        raise

    finally:

        if conn is not None:
            conn.close()
            print("\n[CONNECTION] Snowflake connection closed.")


# ==================================================
# MAIN
# ==================================================

if __name__ == "__main__":

    if len(sys.argv) != 2:
        raise ValueError(
            "Usage: python snowflake/deploy.py dev|prod"
        )

    environment = sys.argv[1].lower()

    if environment not in ("dev", "prod"):
        raise ValueError(
            "Invalid environment. Allowed values: dev, prod"
        )

    deploy(environment)
