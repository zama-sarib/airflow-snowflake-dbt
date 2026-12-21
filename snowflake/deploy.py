
import os
import re
import sys
from pathlib import Path

import yaml
import snowflake.connector
from jinja2 import Environment
from snowflake.connector.util_text import split_statements


# --------------------------------------------------
# PATH CONFIGURATION
# --------------------------------------------------

ROOT = Path(__file__).parent.parent

CONFIG_FILE = ROOT / "dags" / "config" / "environments.yaml"
SQL_DIR = ROOT / "snowflake" / "deployment"


# --------------------------------------------------
# VALIDATE SNOWFLAKE IDENTIFIERS
# --------------------------------------------------

def validate_identifier(value):

    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Invalid Snowflake identifier: {value}")

    return value


# --------------------------------------------------
# DEPLOYMENT FUNCTION
# --------------------------------------------------

def deploy(environment):

    conn = None
    current_file = "Not started"
    current_statement = 0

    try:

        # ------------------------------------------
        # LOAD ENVIRONMENT CONFIGURATION
        # ------------------------------------------

        print("=" * 60)
        print(f"Starting Snowflake deployment: {environment.upper()}")
        print("=" * 60)

        with open(CONFIG_FILE, "r") as file:
            environments = yaml.safe_load(file)["environments"]

        if environment not in environments:
            raise ValueError(f"Unknown environment: {environment}")

        config = environments[environment]

        database = validate_identifier(config["database"])
        schema = validate_identifier(config["schema"])
        stage = validate_identifier(config["stage"])

        # ------------------------------------------
        # VALIDATE SQL DIRECTORY
        # ------------------------------------------

        if not SQL_DIR.exists():
            raise FileNotFoundError(f"SQL directory not found: {SQL_DIR}")

        sql_files = sorted(SQL_DIR.glob("*.sql"))

        if not sql_files:
            raise FileNotFoundError(f"No SQL files found in: {SQL_DIR}")

        # ------------------------------------------
        # SNOWFLAKE CONNECTION
        # ------------------------------------------

        print("\nConnecting to Snowflake...")
        print(f"Environment : {environment.upper()}")
        print(f"Account     : {os.environ['SNOWFLAKE_ACCOUNT']}")
        print(f"User        : {os.environ['SNOWFLAKE_USER']}")
        print(f"Warehouse   : {os.environ['SNOWFLAKE_WAREHOUSE']}")
        print(f"Role        : {os.environ['SNOWFLAKE_ROLE']}")
        print(f"Database    : {database}")
        print(f"Schema      : {schema}")
        print(f"Stage       : {stage}")

        conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            password=os.environ["SNOWFLAKE_PASSWORD"],
            warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
            role=os.environ["SNOWFLAKE_ROLE"],
            database=database,
            schema=schema,
        )

        print("\nSnowflake connection successful.")

        # ------------------------------------------
        # JINJA ENVIRONMENT
        # ------------------------------------------

        template_env = Environment(autoescape=False)

        total_statements = 0

        # ------------------------------------------
        # EXECUTE SQL FILES
        # ------------------------------------------

        with conn.cursor() as cursor:

            for sql_file in sql_files:

                current_file = sql_file.name
                current_statement = 0

                print("\n" + "-" * 60)
                print(f"Deploying file: {current_file}")
                print("-" * 60)

                # Read SQL file
                sql_template = sql_file.read_text(encoding="utf-8")

                # Render Jinja variables
                sql = template_env.from_string(sql_template).render(
                    database=database,
                    schema=schema,
                    stage=stage,
                )

                # Split multiple SQL statements
                statements = split_statements(sql)

                for statement, _ in statements:

                    statement = statement.strip()

                    if not statement:
                        continue

                    current_statement += 1
                    total_statements += 1

                    print(
                        f"[{current_file}] "
                        f"Executing statement #{current_statement}"
                    )

                    cursor.execute(statement)

                    print(
                        f"[{current_file}] "
                        f"Statement #{current_statement} completed successfully."
                    )

                print(
                    f"Successfully deployed {current_file} "
                    f"({current_statement} statements)."
                )

        # ------------------------------------------
        # DEPLOYMENT SUMMARY
        # ------------------------------------------

        print("\n" + "=" * 60)
        print("SNOWFLAKE DEPLOYMENT COMPLETED SUCCESSFULLY")
        print("=" * 60)
        print(f"Environment       : {environment.upper()}")
        print(f"SQL files deployed: {len(sql_files)}")
        print(f"Statements executed: {total_statements}")
        print("=" * 60)

    except Exception as e:

        print("\n" + "=" * 60)
        print("SNOWFLAKE DEPLOYMENT FAILED")
        print("=" * 60)
        print(f"Environment : {environment.upper()}")
        print(f"SQL file    : {current_file}")

        if current_statement:
            print(f"Statement   : #{current_statement}")

        print(f"Error       : {e}")
        print("=" * 60)

        raise

    finally:

        if conn is not None:
            conn.close()
            print("\nSnowflake connection closed.")


# --------------------------------------------------
# MAIN
# --------------------------------------------------

if __name__ == "__main__":

    if len(sys.argv) != 2:
        raise ValueError("Usage: python deploy.py dev|prod")

    deploy(sys.argv[1].lower())
