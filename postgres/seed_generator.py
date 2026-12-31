"""Synthetic workload generator for the LedgerFlow source database.

Produces a realistic, *seeded* (reproducible) stream of changes against the
`shop` database: inserts, valid order-status transitions, product price
changes, payments, and order deletes (which cascade to items and payments).

Invariant held at insert time: an order's `total_amount` equals the sum of its
order_items (quantity * unit_price). Later product price changes do not rewrite
the unit_price already snapshotted on an item, so the invariant stays true.

Usage:
    python postgres/seed_generator.py --seed 42 --rate 10 --duration 30

Connection comes from the standard POSTGRES_* environment variables (see
.env.example); defaults target the local docker-compose Postgres.
"""

from __future__ import annotations

import argparse
import os
import random
import time
from decimal import ROUND_HALF_UP, Decimal

# --- Pure domain logic (unit-tested; no database required) ------------------

# Allowed order-status transitions. A status mapping to [] is terminal.
ORDER_STATUS_TRANSITIONS: dict[str, list[str]] = {
    "pending": ["confirmed", "cancelled"],
    "confirmed": ["shipped", "cancelled"],
    "shipped": ["delivered"],
    "delivered": [],
    "cancelled": [],
}

CUSTOMER_STATUSES = ["active", "inactive", "blocked"]
PAYMENT_STATUSES = ["pending", "succeeded", "failed", "refunded"]
CURRENCIES = ["USD", "EUR", "GBP"]
PRODUCT_CATEGORIES = ["books", "electronics", "home", "toys", "grocery", "apparel"]

CENTS = Decimal("0.01")


def money(value: Decimal | float | int | str) -> Decimal:
    """Quantize a value to 2 decimal places, matching NUMERIC(12,2)."""
    return Decimal(str(value)).quantize(CENTS, rounding=ROUND_HALF_UP)


def order_total(items: list[tuple[int, Decimal]]) -> Decimal:
    """Sum of quantity * unit_price over (quantity, unit_price) item tuples."""
    total = sum((Decimal(qty) * unit_price for qty, unit_price in items), Decimal("0"))
    return money(total)


def is_valid_transition(current: str, nxt: str) -> bool:
    """True if `current` -> `nxt` is an allowed order-status transition."""
    return nxt in ORDER_STATUS_TRANSITIONS.get(current, [])


def next_order_status(current: str, rng: random.Random) -> str | None:
    """Pick a valid next status for `current`, or None if terminal."""
    options = ORDER_STATUS_TRANSITIONS.get(current, [])
    return rng.choice(options) if options else None


# --- Database-driven generator ---------------------------------------------


def _dsn() -> str:
    return (
        f"host={os.getenv('POSTGRES_HOST', 'localhost')} "
        f"port={os.getenv('POSTGRES_PORT', '5433')} "
        f"dbname={os.getenv('POSTGRES_DB', 'shop')} "
        f"user={os.getenv('POSTGRES_USER', 'app')} "
        f"password={os.getenv('POSTGRES_PASSWORD', 'change_me_app')}"
    )


class Workload:
    """Holds the DB connection, the RNG, and caches of live entity ids."""

    def __init__(self, conn, rng: random.Random) -> None:
        self.conn = conn
        self.rng = rng
        self.customer_ids: list[int] = []
        self.product_prices: dict[int, Decimal] = {}
        self.open_orders: dict[int, str] = {}  # order_id -> status (non-deleted)

    # -- seeding -------------------------------------------------------------
    def ensure_reference_data(self, n_customers: int, n_products: int) -> None:
        with self.conn.cursor() as cur:
            cur.execute("SELECT customer_id FROM customers ORDER BY customer_id")
            self.customer_ids = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT product_id, price FROM products ORDER BY product_id")
            self.product_prices = {r[0]: r[1] for r in cur.fetchall()}
            cur.execute("SELECT order_id, status FROM orders ORDER BY order_id")
            self.open_orders = {r[0]: r[1] for r in cur.fetchall()}

        while len(self.customer_ids) < n_customers:
            self.insert_customer()
        while len(self.product_prices) < n_products:
            self.insert_product()

    # -- individual actions --------------------------------------------------
    def insert_customer(self) -> None:
        email = f"user{self.rng.randint(0, 10**9)}@example.com"
        country = self.rng.choice(["US", "GB", "DE", "FR", "ES", "NL"])
        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO customers (email, country) VALUES (%s, %s) RETURNING customer_id",
                (email, country),
            )
            self.customer_ids.append(cur.fetchone()[0])

    def insert_product(self) -> None:
        name = f"product-{self.rng.randint(0, 10**9)}"
        category = self.rng.choice(PRODUCT_CATEGORIES)
        price = money(self.rng.uniform(1, 500))
        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO products (name, category, price) VALUES (%s, %s, %s) "
                "RETURNING product_id",
                (name, category, price),
            )
            self.product_prices[cur.fetchone()[0]] = price

    def update_product_price(self) -> None:
        if not self.product_prices:
            return
        product_id = self.rng.choice(list(self.product_prices))
        new_price = money(self.rng.uniform(1, 500))
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE products SET price = %s WHERE product_id = %s",
                (new_price, product_id),
            )
        self.product_prices[product_id] = new_price

    def update_customer_status(self) -> None:
        if not self.customer_ids:
            return
        customer_id = self.rng.choice(self.customer_ids)
        status = self.rng.choice(CUSTOMER_STATUSES)
        with self.conn.cursor() as cur:
            cur.execute(
                "UPDATE customers SET status = %s WHERE customer_id = %s",
                (status, customer_id),
            )

    def insert_order(self) -> None:
        if not self.customer_ids or not self.product_prices:
            return
        customer_id = self.rng.choice(self.customer_ids)
        currency = self.rng.choice(CURRENCIES)
        n_items = self.rng.randint(1, min(4, len(self.product_prices)))
        chosen = self.rng.sample(list(self.product_prices), n_items)
        items = [(self.rng.randint(1, 5), self.product_prices[pid]) for pid in chosen]
        total = order_total(items)

        with self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO orders (customer_id, status, total_amount, currency) "
                "VALUES (%s, 'pending', %s, %s) RETURNING order_id",
                (customer_id, total, currency),
            )
            order_id = cur.fetchone()[0]
            for (qty, unit_price), product_id in zip(items, chosen, strict=True):
                cur.execute(
                    "INSERT INTO order_items (order_id, product_id, quantity, unit_price) "
                    "VALUES (%s, %s, %s, %s)",
                    (order_id, product_id, qty, unit_price),
                )
        self.open_orders[order_id] = "pending"

    def advance_order_status(self) -> None:
        candidates = [oid for oid, st in self.open_orders.items() if ORDER_STATUS_TRANSITIONS[st]]
        if not candidates:
            return
        order_id = self.rng.choice(candidates)
        nxt = next_order_status(self.open_orders[order_id], self.rng)
        if nxt is None:
            return
        with self.conn.cursor() as cur:
            cur.execute("UPDATE orders SET status = %s WHERE order_id = %s", (nxt, order_id))
        self.open_orders[order_id] = nxt

    def insert_payment(self) -> None:
        if not self.open_orders:
            return
        order_id = self.rng.choice(list(self.open_orders))
        with self.conn.cursor() as cur:
            cur.execute("SELECT total_amount FROM orders WHERE order_id = %s", (order_id,))
            row = cur.fetchone()
            if row is None:
                self.open_orders.pop(order_id, None)
                return
            amount = row[0]
            status = self.rng.choices(PAYMENT_STATUSES, weights=[2, 6, 1, 1], k=1)[0]
            processed = status in ("succeeded", "failed", "refunded")
            cur.execute(
                "INSERT INTO payments (order_id, amount, payment_status, processed_at) "
                "VALUES (%s, %s, %s, %s)",
                (order_id, amount, status, "now()" if processed else None),
            )

    def delete_order(self) -> None:
        if not self.open_orders:
            return
        order_id = self.rng.choice(list(self.open_orders))
        with self.conn.cursor() as cur:
            cur.execute("DELETE FROM orders WHERE order_id = %s", (order_id,))
        self.open_orders.pop(order_id, None)

    # -- driver --------------------------------------------------------------
    ACTIONS: list[tuple[str, int]] = [
        ("insert_order", 30),
        ("advance_order_status", 25),
        ("insert_payment", 20),
        ("update_product_price", 8),
        ("update_customer_status", 6),
        ("insert_customer", 4),
        ("insert_product", 3),
        ("delete_order", 4),
    ]

    def step(self) -> None:
        names = [a for a, _ in self.ACTIONS]
        weights = [w for _, w in self.ACTIONS]
        action = self.rng.choices(names, weights=weights, k=1)[0]
        getattr(self, action)()

    def counts(self) -> dict[str, int]:
        tables = ["customers", "products", "orders", "order_items", "payments"]
        result: dict[str, int] = {}
        with self.conn.cursor() as cur:
            for table in tables:
                cur.execute(f"SELECT count(*) FROM {table}")  # noqa: S608 (fixed table list)
                result[table] = cur.fetchone()[0]
        return result


def run(args: argparse.Namespace) -> dict[str, int]:
    import psycopg  # imported lazily so pure-logic tests need no driver

    rng = random.Random(args.seed)
    with psycopg.connect(args.dsn, autocommit=True) as conn:
        wl = Workload(conn, rng)
        wl.ensure_reference_data(args.customers, args.products)

        interval = 1.0 / args.rate if args.rate > 0 else 0.0
        if args.events is not None:
            # Fixed step count: fully reproducible for a given seed.
            for _ in range(args.events):
                wl.step()
                if interval:
                    time.sleep(interval)
        else:
            # Duration-based: the seed fixes the action *sequence*, but how many
            # steps fit the wall-clock window depends on the machine.
            deadline = time.monotonic() + args.duration
            while time.monotonic() < deadline:
                wl.step()
                if interval:
                    time.sleep(interval)
        return wl.counts()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="LedgerFlow synthetic workload generator")
    p.add_argument("--seed", type=int, default=42, help="RNG seed (reproducible runs)")
    p.add_argument("--rate", type=float, default=10.0, help="events per second")
    p.add_argument("--duration", type=float, default=15.0, help="run time in seconds")
    p.add_argument(
        "--events",
        type=int,
        default=None,
        help="run exactly N events (overrides --duration; fully reproducible)",
    )
    p.add_argument("--customers", type=int, default=20, help="minimum seeded customers")
    p.add_argument("--products", type=int, default=15, help="minimum seeded products")
    p.add_argument("--dsn", default=_dsn(), help="psycopg connection string")
    return p.parse_args(argv)


def main() -> None:
    args = parse_args()
    counts = run(args)
    print("Row counts after generation:")
    for table, n in counts.items():
        print(f"  {table:<12} {n:>8}")


if __name__ == "__main__":
    main()
