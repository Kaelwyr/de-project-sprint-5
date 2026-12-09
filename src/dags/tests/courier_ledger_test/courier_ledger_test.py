import logging
from os import path

from airflow.models import Variable

from lib import PgConnect, read_sql_query


def _test_sql_dir() -> str:
    """Папка с тестовыми .sql — из Airflow Variable."""
    sql_dir = Variable.get("couriers_ledger_test_path")
    if not path.isdir(sql_dir):
        raise FileNotFoundError(f"SQL dir not found: {sql_dir}")
    return sql_dir


def init_test_schema(pg: PgConnect, log: logging.Logger) -> None:
    sql_path = path.join(_test_sql_dir(), "00_init_schema.sql")
    if not path.exists(sql_path):
        raise FileNotFoundError(f"SQL file not found: {sql_path}")
    with pg.connection() as conn, conn.cursor() as cur:
        cur.execute(read_sql_query(sql_path))
    log.info("Created test schema from %s", sql_path)

def seed_test_data(pg: PgConnect, log: logging.Logger) -> None:
    sql_path = path.join(_test_sql_dir(), "01_seed_dds_test_data.sql")
    if not path.exists(sql_path):
        raise FileNotFoundError(f"SQL file not found: {sql_path}")
    with pg.connection() as conn, conn.cursor() as cur:
        cur.execute(read_sql_query(sql_path))
    log.info("Seeded dds test data from %s", sql_path)
    
def fill_actual(pg: PgConnect, log: logging.Logger) -> None:
    sql_path = path.join(_test_sql_dir(), "02_couriers_ledger_actual.sql")
    if not path.exists(sql_path):
        raise FileNotFoundError(f"SQL file not found: {sql_path}")
    with pg.connection() as conn, conn.cursor() as cur:
        cur.execute(read_sql_query(sql_path))
    log.info("Loaded couriers_ledger_actual from %s", sql_path)

def check_actual_vs_expected(pg: PgConnect, log: logging.Logger) -> bool:
    sql_path = path.join(_test_sql_dir(), "03_check_actual_vs_expected.sql")
    if not path.exists(sql_path):
        raise FileNotFoundError(f"SQL file not found: {sql_path}")
    with pg.connection() as conn, conn.cursor() as cur:
        cur.execute(read_sql_query(sql_path))
        cur.execute(
            """
            SELECT test_result
            FROM public_test.testing_result
            WHERE test_name = 'courier_ledger_test'
            ORDER BY id DESC
            LIMIT 1
            """
        )
        row = cur.fetchone()
    if row is None:
        log.error("No row in public_test.testing_result for courier_ledger_test")
        return False
    log.info("courier_ledger_test test_result = %s", row[0])
    return bool(row[0])