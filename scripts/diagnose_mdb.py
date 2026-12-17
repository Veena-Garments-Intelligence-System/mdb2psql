from collections import Counter
import os

from src.mdb_sync.config import settings
from src.mdb_sync.core.introspector import introspect_mdb
from src.mdb_sync.scheduler.sync_scheduler import default_open_mdb_readonly


def check_table(cursor, table_name: str) -> None:
    print(f"\nChecking table: {table_name}")
    try:
        cursor.execute(f"SELECT TOP 1 * FROM [{table_name}]")
        columns = [column[0] for column in cursor.description]
        print(f"Columns ({len(columns)}): {columns}")
        row = cursor.fetchone()
        if row:
            print(f"Sample row: {dict(zip(columns, row))}")
        else:
            print("No rows found.")
    except Exception as e:
        print(f"Error reading table {table_name}: {e}")


def main() -> None:
    mdb_path = os.path.normpath(settings.MDB_PATH)
    exists = os.path.exists(mdb_path)
    size = os.path.getsize(mdb_path) if exists else None
    print(f"MDB_PATH={settings.MDB_PATH!r} normalized={mdb_path!r} exists={exists} size={size}")
    print(f"MDB_DRIVER={settings.MDB_DRIVER!r} IS_MDBTOOLS={settings.IS_MDBTOOLS}")

    with default_open_mdb_readonly(settings.MDB_PATH, settings.MDB_DRIVER) as conn:
        cursor = conn.cursor()
        raw_rows = list(cursor.tables())
        type_counts = Counter((getattr(r, "table_type", None) or "").upper() for r in raw_rows)
        sample_rows = [
            (getattr(r, "table_name", None), getattr(r, "table_type", None))
            for r in raw_rows[:25]
        ]
        print(f"Raw cursor.tables() count={len(raw_rows)} table_types={dict(type_counts)}")
        print(f"Sample raw rows (first 25): {sample_rows}")

        try:
            catalog = introspect_mdb(conn, mdb_path=mdb_path, is_mdbtools=settings.IS_MDBTOOLS)
            print(f"introspect_mdb() catalog count={len(catalog)} tables={[t.name for t in catalog]}")
        except Exception as e:
            print(f"introspect_mdb() error: {e}")

        check_table(cursor, "BILL_MASTER")
        check_table(cursor, "ReturnGoods")
        check_table(cursor, "ReturnsGood_master")


if __name__ == "__main__":
    main()

