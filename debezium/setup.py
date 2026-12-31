"""Register (or update) the LedgerFlow CDC pipeline. Safe to run twice.

Steps, in order:
  1. Create/refresh the dedicated least-privilege `debezium` Postgres role and
     the publication it streams (run as the superuser over `docker compose exec`).
  2. Create the CDC topics (delegates to create-topics.sh).
  3. Register or update the Debezium connector via the Kafka Connect REST API,
     injecting the role password from the environment.

The password is read from DEBEZIUM_PG_PASSWORD and is never printed or passed as
a command-line argument (it is piped to psql via stdin and sent in the REST body).
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
CONFIG_FILE = HERE / "connector-config.json"
PASSWORD_PLACEHOLDER = "${DEBEZIUM_PG_PASSWORD}"

COMPOSE = os.getenv("COMPOSE", "docker compose").split()
CONNECT_URL = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083")

SUPERUSER = os.getenv("POSTGRES_USER", "app")
SHOP_DB = os.getenv("POSTGRES_DB", "shop")
DEBEZIUM_USER = "debezium"
DEBEZIUM_PASSWORD = os.getenv("DEBEZIUM_PG_PASSWORD", "change_me_debezium")
PUBLICATION = "dbz_ledgerflow"

CAPTURED_TABLES = [
    "public.customers",
    "public.products",
    "public.orders",
    "public.order_items",
    "public.payments",
    "public.debezium_heartbeat",
]


def _psql(sql: str) -> None:
    """Run SQL as the superuser via docker compose exec, SQL piped on stdin."""
    cmd = [
        *COMPOSE,
        "exec",
        "-T",
        "postgres",
        "psql",
        "-U",
        SUPERUSER,
        "-d",
        SHOP_DB,
        "-v",
        "ON_ERROR_STOP=1",
        "-f",
        "-",
    ]
    subprocess.run(cmd, input=sql.encode(), check=True)


def setup_database() -> None:
    """Idempotently create the role, grants, and publication."""
    # The password is interpolated into a quoted SQL literal. It is synthetic and
    # local; psql reads this from stdin, so it is not exposed in process args.
    pw_literal = "'" + DEBEZIUM_PASSWORD.replace("'", "''") + "'"
    tables = ", ".join(CAPTURED_TABLES)
    sql = f"""
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{DEBEZIUM_USER}') THEN
        CREATE ROLE {DEBEZIUM_USER} WITH LOGIN REPLICATION PASSWORD {pw_literal};
    ELSE
        ALTER ROLE {DEBEZIUM_USER} WITH LOGIN REPLICATION PASSWORD {pw_literal};
    END IF;
END
$$;

GRANT CONNECT ON DATABASE {SHOP_DB} TO {DEBEZIUM_USER};
GRANT USAGE ON SCHEMA public TO {DEBEZIUM_USER};
GRANT SELECT ON ALL TABLES IN SCHEMA public TO {DEBEZIUM_USER};
-- heartbeat.action.query runs as the debezium role and needs to write the beat.
GRANT UPDATE ON public.debezium_heartbeat TO {DEBEZIUM_USER};

-- Pre-create the publication as superuser (least privilege: the debezium role
-- never needs table ownership). Only create if absent so re-runs don't disrupt
-- a live connector.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_publication WHERE pubname = '{PUBLICATION}') THEN
        EXECUTE 'CREATE PUBLICATION {PUBLICATION} FOR TABLE {tables}';
    END IF;
END
$$;
"""
    print("1. Database role + publication...")
    _psql(sql)
    print("   ok: role, grants, publication in place")


def create_topics() -> None:
    print("2. Topics...")
    subprocess.run(["bash", str(HERE / "create-topics.sh")], check=True)


def register_connector() -> None:
    print("3. Connector...")
    doc = json.loads(CONFIG_FILE.read_text())
    name = doc["name"]
    config = doc["config"]
    if config.get("database.password") != PASSWORD_PLACEHOLDER:
        raise SystemExit(
            f"expected password placeholder {PASSWORD_PLACEHOLDER} in connector-config.json"
        )
    config["database.password"] = DEBEZIUM_PASSWORD

    # PUT /connectors/<name>/config creates or updates (idempotent upsert).
    body = json.dumps(config).encode()
    req = urllib.request.Request(
        f"{CONNECT_URL}/connectors/{name}/config",
        data=body,
        method="PUT",
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req) as resp:
            status = resp.status
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace")
        raise SystemExit(f"connector registration failed ({exc.code}): {detail}") from exc
    print(f"   ok: '{name}' registered/updated (HTTP {status})")


def main() -> None:
    setup_database()
    create_topics()
    register_connector()
    print("\nCDC pipeline is set up. Check status with:")
    print("  curl -s localhost:8083/connectors/ledgerflow-postgres/status | python3 -m json.tool")


if __name__ == "__main__":
    sys.exit(main())
