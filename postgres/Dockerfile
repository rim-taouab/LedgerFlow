# LedgerFlow source Postgres: stock image with the schema baked in.
# Baking init.sql (rather than bind-mounting it) keeps the stack portable and
# avoids host file-sharing/permission issues on Docker Desktop.
FROM postgres:18.7

COPY init.sql /docker-entrypoint-initdb.d/init.sql
