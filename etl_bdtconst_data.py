#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ETL: создание и загрузка BCAI_ITM, BCAITECH и BDTCONST в PostgreSQL (schema lt).

Использование:
    python etl_bdtconst_data.py
    python etl_bdtconst_data.py "C:\\Users\\divan\\PycharmProjects\\pythonProject"
"""

import argparse
import logging
import os
import sys
from decimal import Decimal, InvalidOperation

missing = []
try:
    import pandas as pd
except ImportError:
    missing.append("pandas")
try:
    import psycopg2
    import psycopg2.extras
except ImportError:
    missing.append("psycopg2-binary")
try:
    import openpyxl  # noqa: F401
except ImportError:
    missing.append("openpyxl")

if missing:
    print("Установите недостающие пакеты командой:")
    print(f"    pip install {' '.join(missing)}")
    sys.exit(1)

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "postgres",
    "user": "postgres",
    "password": "123456",
    "client_encoding": "UTF8",
}

SCHEMA = "lt"
BATCH_SIZE = 500

SPRAV_FILENAME = "Spravochniki.xlsx"
DATA_FILENAME = "BDTCONST_DATA.XLSX"

REF_MAP = {
    "BCAI_ITM": ("bcai_itm", "bcai_itm", True),
    "BCAITECH": ("bcaitech", "bcaitech", True),
}

DATA_COL_MAP = {
    "currency": "currency",
    "bcai_itm": "bcai_itm",
    "bcaitech": "bcaitech",
    "bcbdgform": "bcbdgform",
    "calmonth": "calmonth",
    "calquarter": "calquarter",
    "calyear": "calyear",
    "bcplnunit": "bcplnunit",
    "bctkfstat": "bctkfstat",
    "тип периода": "bctperiod",
    "bcversion": "bcversion",
    "bfkpi_val": "bfkpi_val",
}

PK_COLS = [
    "currency",
    "bcai_itm",
    "bcaitech",
    "bcbdgform",
    "calmonth",
    "calquarter",
    "calyear",
    "bcplnunit",
    "bctkfstat",
    "bctperiod",
    "bcversion",
]

DEFAULTS = {
    "currency": "",
    "bcai_itm": "",
    "bcaitech": "",
    "bcbdgform": "",
    "calmonth": "",
    "calquarter": "",
    "calyear": "",
    "bcplnunit": "",
    "bctkfstat": "",
    "bctperiod": "",
    "bcversion": "",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger(__name__)


def resolve_base_dir(arg_dir: str | None) -> str:
    if arg_dir:
        return os.path.abspath(arg_dir)
    return os.path.dirname(os.path.abspath(__file__))


def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def parse_decimal(val):
    if pd.isna(val):
        return None
    text = str(val).strip().replace(",", ".")
    if text == "":
        return None
    try:
        return float(Decimal(text))
    except InvalidOperation:
        return None


def normalize_col(name: str) -> str:
    return str(name).strip().lower()


def create_target_tables(conn) -> None:
    ddl = f"""
    CREATE SCHEMA IF NOT EXISTS {SCHEMA};

    CREATE TABLE IF NOT EXISTS {SCHEMA}.bcai_itm (
        bcai_itm VARCHAR(10) PRIMARY KEY,
        text VARCHAR NOT NULL DEFAULT ''
    );

    CREATE TABLE IF NOT EXISTS {SCHEMA}.bcaitech (
        bcaitech VARCHAR(10) PRIMARY KEY,
        text VARCHAR NOT NULL DEFAULT ''
    );

    CREATE TABLE IF NOT EXISTS {SCHEMA}.bdtconst (
        currency   CHAR(5)     NOT NULL DEFAULT '',
        bcai_itm   VARCHAR(10) NOT NULL DEFAULT '',
        bcaitech   VARCHAR(10) NOT NULL DEFAULT '',
        bcbdgform  VARCHAR(10) NOT NULL DEFAULT '',
        calmonth   VARCHAR(10) NOT NULL DEFAULT '',
        calquarter VARCHAR(10) NOT NULL DEFAULT '',
        calyear    VARCHAR(10) NOT NULL DEFAULT '',
        bcplnunit  VARCHAR(10) NOT NULL DEFAULT '',
        bctkfstat  VARCHAR(10) NOT NULL DEFAULT '',
        bctperiod  VARCHAR(10) NOT NULL DEFAULT '',
        bcversion  VARCHAR(10) NOT NULL DEFAULT '',
        bfkpi_val  NUMERIC(17,2),
        CONSTRAINT pk_bdtconst PRIMARY KEY (
            currency, bcai_itm, bcaitech, bcbdgform, calmonth,
            calquarter, calyear, bcplnunit, bctkfstat, bctperiod, bcversion
        )
    );
    """
    with conn.cursor() as cur:
        cur.execute(ddl)
    conn.commit()
    log.info("Таблицы lt.bcai_itm, lt.bcaitech, lt.bdtconst готовы.")


def load_references(conn, sprav_file: str) -> None:
    if not os.path.exists(sprav_file):
        raise FileNotFoundError(f"Файл не найден: {sprav_file}")

    xl = pd.ExcelFile(sprav_file)
    with conn.cursor() as cur:
        for sheet_name, (pg_table, pk_col, has_text) in REF_MAP.items():
            if sheet_name not in xl.sheet_names:
                log.warning("Лист '%s' не найден в %s", sheet_name, sprav_file)
                continue

            df = xl.parse(sheet_name, dtype=str)
            df.columns = [normalize_col(c) for c in df.columns]
            pk_lower = pk_col.lower()
            if pk_lower not in df.columns:
                log.warning("Колонка '%s' отсутствует в листе '%s'", pk_col, sheet_name)
                continue

            df = df.dropna(subset=[pk_lower])
            df[pk_lower] = df[pk_lower].astype(str).str.strip()
            df = df[df[pk_lower] != ""].drop_duplicates(subset=[pk_lower])
            if has_text:
                if "text" not in df.columns:
                    df["text"] = ""
                df["text"] = df["text"].fillna("").astype(str).str.strip()
                rows = list(zip(df[pk_lower], df["text"]))
                sql = (
                    f"INSERT INTO {SCHEMA}.{pg_table} ({pk_lower}, text) VALUES (%s, %s) "
                    f"ON CONFLICT ({pk_lower}) DO UPDATE SET text = EXCLUDED.text"
                )
            else:
                rows = [(v,) for v in df[pk_lower]]
                sql = (
                    f"INSERT INTO {SCHEMA}.{pg_table} ({pk_lower}) VALUES (%s) "
                    f"ON CONFLICT ({pk_lower}) DO NOTHING"
                )

            for i in range(0, len(rows), BATCH_SIZE):
                psycopg2.extras.execute_batch(cur, sql, rows[i : i + BATCH_SIZE])

            conn.commit()
            log.info("Загружен справочник %s: %d строк", pg_table, len(rows))


def add_missing_refs_from_data(conn, df: pd.DataFrame) -> None:
    with conn.cursor() as cur:
        for col, table_name in [("bcai_itm", "bcai_itm"), ("bcaitech", "bcaitech")]:
            values = set(df[col].dropna().astype(str).str.strip()) - {""}
            if not values:
                continue

            cur.execute(f"SELECT {col} FROM {SCHEMA}.{table_name}")
            existing = {str(r[0]).strip() for r in cur.fetchall()}
            missing_values = sorted(values - existing)
            if not missing_values:
                continue

            rows = [(v, "[не в справочнике]") for v in missing_values]
            psycopg2.extras.execute_batch(
                cur,
                f"INSERT INTO {SCHEMA}.{table_name} ({col}, text) VALUES (%s, %s) "
                f"ON CONFLICT ({col}) DO NOTHING",
                rows,
            )
            log.warning(
                "В справочник %s добавлены заглушки: %d значений",
                table_name,
                len(missing_values),
            )
    conn.commit()


def load_bdtconst_data(conn, data_file: str) -> None:
    if not os.path.exists(data_file):
        raise FileNotFoundError(f"Файл не найден: {data_file}")

    df = pd.read_excel(data_file, dtype=str)
    df.columns = [normalize_col(c) for c in df.columns]

    # Часто встречаемый алиас в выгрузках с проблемной кодировкой.
    if "тип периода" not in df.columns and "��� �������" in df.columns:
        df["тип периода"] = df["��� �������"]

    df = df.rename(columns=DATA_COL_MAP)

    for col, default in DEFAULTS.items():
        if col not in df.columns:
            df[col] = default

    for col in PK_COLS:
        df[col] = df[col].fillna("").astype(str).str.strip()

    if "bfkpi_val" not in df.columns:
        df["bfkpi_val"] = None
    df["bfkpi_val"] = df["bfkpi_val"].apply(parse_decimal)

    before = len(df)
    df = df[df["calyear"] != ""]
    skipped = before - len(df)
    if skipped:
        log.warning("Пропущено строк с пустым calyear: %d", skipped)

    add_missing_refs_from_data(conn, df)

    insert_cols = PK_COLS + ["bfkpi_val"]
    cols_sql = ", ".join(insert_cols)
    vals_sql = ", ".join(["%s"] * len(insert_cols))
    pk_sql = ", ".join(PK_COLS)
    sql = (
        f"INSERT INTO {SCHEMA}.bdtconst ({cols_sql}) VALUES ({vals_sql}) "
        f"ON CONFLICT ({pk_sql}) DO UPDATE SET bfkpi_val = EXCLUDED.bfkpi_val"
    )

    rows = [
        tuple(record[col] for col in insert_cols)
        for record in df[insert_cols].to_dict(orient="records")
    ]

    inserted = 0
    with conn.cursor() as cur:
        for i in range(0, len(rows), BATCH_SIZE):
            batch = rows[i : i + BATCH_SIZE]
            psycopg2.extras.execute_batch(cur, sql, batch)
            inserted += len(batch)
    conn.commit()
    log.info("Загружено в lt.bdtconst: %d строк", inserted)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "Создание и загрузка lt.bcai_itm, lt.bcaitech, lt.bdtconst "
            "из Spravochniki.xlsx и BDTCONST_DATA.XLSX"
        )
    )
    parser.add_argument("dir", nargs="?", default=None, help="Папка с Excel-файлами")
    args = parser.parse_args()

    base_dir = resolve_base_dir(args.dir)
    sprav_file = os.path.join(base_dir, SPRAV_FILENAME)
    data_file = os.path.join(base_dir, DATA_FILENAME)
    log.info("Папка с файлами: %s", base_dir)
    log.info("Справочники: %s", sprav_file)
    log.info("Данные: %s", data_file)

    conn = get_connection()
    try:
        create_target_tables(conn)
        load_references(conn, sprav_file)
        load_bdtconst_data(conn, data_file)
        log.info("ETL BDTCONST завершён успешно.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
