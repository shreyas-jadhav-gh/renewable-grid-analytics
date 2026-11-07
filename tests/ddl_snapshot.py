"""A snapshot of the database catalog for the schemas the pipeline owns, used to prove that startup DDL changes nothing.

Shared by tests/test_ddl_no_lock.py and by the one-off before/after comparison made when sql/012 is applied to the live database.
Read-only: SELECTs on pg_catalog only.
"""

from sqlalchemy.engine import Connection

SCHEMAS = ("raw", "clean", "analytics", "ops")

QUERIES = {
    "columns": """
        SELECT n.nspname || '.' || c.relname || '.' || a.attname || ' ' || format_type(a.atttypid, a.atttypmod)
               || CASE WHEN a.attnotnull THEN ' NOT NULL' ELSE '' END || COALESCE(' DEFAULT ' || pg_get_expr(d.adbin, d.adrelid), '')
        FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
        LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum
        WHERE n.nspname = ANY(%(schemas)s) AND c.relkind IN ('r', 'p') AND a.attnum > 0 AND NOT a.attisdropped
        ORDER BY 1
    """,
    "indexes": "SELECT schemaname || '.' || tablename || ' ' || indexname || ' ' || indexdef FROM pg_indexes WHERE schemaname = ANY(%(schemas)s) ORDER BY 1",
    "constraints": """
        SELECT n.nspname || '.' || c.relname || ' ' || k.conname || ' ' || pg_get_constraintdef(k.oid)
        FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ANY(%(schemas)s) ORDER BY 1
    """,
    "owners": "SELECT schemaname || '.' || tablename || ' owner ' || tableowner FROM pg_tables WHERE schemaname = ANY(%(schemas)s) ORDER BY 1",
}
# identities that must not change either when a statement is a true no-op (a dropped and re-added constraint gets a new oid)
IDENTITY_QUERIES = {
    "constraint_oids": """
        SELECT n.nspname || '.' || c.relname || ' ' || k.conname || ' oid ' || k.oid::text
        FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ANY(%(schemas)s) ORDER BY 1
    """,
    "relation_files": """
        SELECT n.nspname || '.' || c.relname || ' oid ' || c.oid::text || ' file ' || c.relfilenode::text
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = ANY(%(schemas)s) AND c.relkind IN ('r', 'p', 'i') ORDER BY 1
    """,
}


def take(conn: Connection, identities: bool = False) -> dict[str, list[str]]:
    """Section name -> sorted lines. `identities=True` adds object ids (they differ between two databases, so only compare snapshots of one)."""
    queries = {**QUERIES, **(IDENTITY_QUERIES if identities else {})}
    return {name: [r[0] for r in conn.exec_driver_sql(sql, {"schemas": list(SCHEMAS)}).fetchall()] for name, sql in queries.items()}


def diff(before: dict[str, list[str]], after: dict[str, list[str]]) -> list[str]:
    """Lines like '- ...' (only before) and '+ ...' (only after), per section; empty = identical."""
    lines: list[str] = []
    for name in before:
        gone = [x for x in before[name] if x not in set(after[name])]
        new = [x for x in after[name] if x not in set(before[name])]
        lines += [f"[{name}] - {x}" for x in gone] + [f"[{name}] + {x}" for x in new]
    return lines
