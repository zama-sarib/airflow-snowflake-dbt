import os
import re
import sys
from pathlib import Path

import yaml
import snowflake.connector
from jinja2 import Environment


ROOT = Path(__file__).parent.parent

CONFIG_FILE = ROOT / "dags"/ "config" / "environments.yaml"
SQL_DIR = ROOT / "snowflake" / "deployments"


def validate_identifier(value):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"Invalid Snowflake identifier: {value}")
    return value


def deploy(environment):

    with open(CONFIG_FILE, "r") as file:
        environments = yaml.safe_load(file)["environments"]

    if environment not in environments:
        raise ValueError(f"Unknown environment: {environment}")

    config = environments[environment]

    database = validate_identifier(config["database"])
    schema = validate_identifier(config["schema"])
    stage = validate_identifier(config["stage"])

    # Credentials are provided by GitHub Secrets
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        role=os.environ["SNOWFLAKE_ROLE"],
        database=database,
        schema=schema,
    )

    template_env = Environment(
        autoescape=False
    )
    print(f"Deploying to Snowflake environment: {environment}")
    print(f'Account: {os.environ["SNOWFLAKE_ACCOUNT"]}')
    print(f'User: {os.environ["SNOWFLAKE_USER"]}')  
    print(f'Password: {os.environ["SNOWFLAKE_PASSWORD"]}')
    print(f'Warehouse: {os.environ["SNOWFLAKE_WAREHOUSE"]}')
    print(f'Role: {os.environ["SNOWFLAKE_ROLE"]}')
    try:
        with conn.cursor() as cursor:

            for sql_file in sorted(SQL_DIR.glob("*.sql")):

                print(f"Deploying {sql_file.name}")

                sql_template = sql_file.read_text()

                sql = template_env.from_string(
                    sql_template
                ).render(
                    database=database,
                    schema=schema,
                    stage=stage,
                )

                cursor.execute(sql)

                print(f"Successfully deployed {sql_file.name}")
    except Exception as e:
        print(f"Error deploying {sql_file.name}: {e}")
        raise

    finally:
        conn.close()


if __name__ == "__main__":

    if len(sys.argv) != 2:
        raise ValueError("Usage: python deploy.py dev|prod")

    deploy(sys.argv[1].lower())