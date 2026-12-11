"""Fixed catalog projections; no source identifiers are interpolated into SQL."""

# Adapted from DAP PR #246's catalog scanner. A single statement keeps the
# schema/relation/column projection on the same catalog snapshot.
POSTGRES = """
SELECT n.nspname, c.relname,
       CASE c.relkind WHEN 'r' THEN 'table' WHEN 'p' THEN 'partitioned_table'
            WHEN 'v' THEN 'view' WHEN 'm' THEN 'materialized_view'
            WHEN 'f' THEN 'foreign_table' END,
       pg_catalog.obj_description(c.oid, 'pg_class'),
       a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod),
       NOT (a.attnotnull OR typ.typnotnull), a.attnum,
       pg_catalog.col_description(c.oid, a.attnum),
       EXISTS (SELECT 1 FROM pg_catalog.pg_index AS i
               CROSS JOIN LATERAL pg_catalog.unnest(i.indkey) WITH ORDINALITY AS k(attnum, pos)
               WHERE i.indrelid = c.oid AND i.indisprimary AND i.indisvalid
                 AND k.attnum = a.attnum AND k.pos <= i.indnkeyatts),
       a.attnum = ANY(p.partattrs)
FROM pg_catalog.pg_namespace AS n
LEFT JOIN pg_catalog.pg_class AS c
       ON c.relnamespace = n.oid AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
LEFT JOIN pg_catalog.pg_attribute AS a
       ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
LEFT JOIN pg_catalog.pg_type AS typ ON typ.oid = a.atttypid
LEFT JOIN pg_catalog.pg_partitioned_table AS p ON p.partrelid = c.oid
WHERE n.nspname = ANY(%s)
  AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
ORDER BY n.nspname, c.relname, a.attnum
"""

# COLUMN_KEY='PRI' can also denote a NOT NULL unique index on a table with no
# explicit primary key. Match the actual PRIMARY constraint instead. Accept
# only an exact direct schema grant; with partial_revokes=OFF MySQL stores
# escaped wildcard characters in that grant's schema name.
MYSQL = """
SELECT s.SCHEMA_NAME, t.TABLE_NAME,
       CASE t.TABLE_TYPE WHEN 'BASE TABLE' THEN 'table' WHEN 'VIEW' THEN 'view' END,
       CASE WHEN t.TABLE_TYPE = 'BASE TABLE' THEN t.TABLE_COMMENT END,
       c.COLUMN_NAME, c.COLUMN_TYPE, c.IS_NULLABLE = 'YES', c.ORDINAL_POSITION,
       c.COLUMN_COMMENT, k.COLUMN_NAME IS NOT NULL, NULL
FROM information_schema.SCHEMATA AS s
LEFT JOIN information_schema.TABLES AS t
       ON t.TABLE_SCHEMA = s.SCHEMA_NAME AND BINARY t.TABLE_SCHEMA = BINARY s.SCHEMA_NAME
      AND t.TABLE_TYPE IN ('BASE TABLE', 'VIEW')
LEFT JOIN information_schema.COLUMNS AS c
       ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND BINARY c.TABLE_SCHEMA = BINARY t.TABLE_SCHEMA
      AND c.TABLE_NAME = t.TABLE_NAME AND BINARY c.TABLE_NAME = BINARY t.TABLE_NAME
LEFT JOIN information_schema.KEY_COLUMN_USAGE AS k
       ON k.TABLE_SCHEMA = c.TABLE_SCHEMA AND BINARY k.TABLE_SCHEMA = BINARY c.TABLE_SCHEMA
      AND k.TABLE_NAME = c.TABLE_NAME AND BINARY k.TABLE_NAME = BINARY c.TABLE_NAME
      AND k.COLUMN_NAME = c.COLUMN_NAME AND k.CONSTRAINT_NAME = 'PRIMARY'
WHERE s.SCHEMA_NAME = %s AND BINARY s.SCHEMA_NAME = BINARY %s
  AND EXISTS (
      SELECT 1 FROM information_schema.SCHEMA_PRIVILEGES AS sp
      WHERE BINARY sp.TABLE_SCHEMA = BINARY CASE WHEN @@GLOBAL.partial_revokes
          THEN s.SCHEMA_NAME
          ELSE REPLACE(REPLACE(REPLACE(s.SCHEMA_NAME, CHAR(92), CONCAT(CHAR(92), CHAR(92))),
                       '_', CONCAT(CHAR(92), '_')), CHAR(37), CONCAT(CHAR(92), CHAR(37))) END
        AND sp.PRIVILEGE_TYPE = 'REFERENCES'
        AND BINARY sp.GRANTEE = BINARY CONCAT(
            QUOTE(LEFT(CURRENT_USER(), CHAR_LENGTH(CURRENT_USER())
                       - CHAR_LENGTH(SUBSTRING_INDEX(CURRENT_USER(), '@', -1)) - 1)),
            '@', QUOTE(SUBSTRING_INDEX(CURRENT_USER(), '@', -1)))
  )
ORDER BY s.SCHEMA_NAME, t.TABLE_NAME, c.ORDINAL_POSITION
"""
