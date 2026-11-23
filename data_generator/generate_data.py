"""
Synthetic retail data generator for the Fabric Retail Lakehouse project.

Produces landing-zone CSV files laid out exactly like the Lakehouse `Files/landing` folder:

    <out>/landing/<entity>/ingest_date=YYYY-MM-DD/<entity>.csv

Entities
--------
customers    - dimension-like, with *changes over time* (city / segment) to exercise SCD Type 2
products     - product catalogue (static after day 1, with occasional price changes)
stores       - store master data (static)
orders       - transactional header, one partition per day
order_items  - transactional lines, one partition per day

Deliberately dirty data (about 2-3 % of rows) is injected so the Silver layer and the
data-quality framework have real work to do:
    * duplicate order rows (late re-delivery)
    * NULL customer_id / product_id
    * negative or zero quantities
    * future-dated orders
    * inconsistent casing / stray whitespace in categorical columns
    * unparseable dates

Usage
-----
    python data_generator/generate_data.py --out ./sample_output --days 30 --orders-per-day 800

Deterministic for a given --seed, so results are reproducible in tests and demos.
"""
from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

# --------------------------------------------------------------------------------------
# Reference data
# --------------------------------------------------------------------------------------
FIRST_NAMES = [
    "Aarav", "Vivaan", "Aditya", "Ananya", "Diya", "Ishaan", "Kavya", "Meera", "Rohan",
    "Saanvi", "Arjun", "Neha", "Rahul", "Priya", "Karan", "Sneha", "Vikram", "Pooja",
    "Amit", "Riya", "John", "Emma", "Liam", "Olivia", "Noah", "Sophia", "Lucas", "Mia",
]
LAST_NAMES = [
    "Sharma", "Patel", "Iyer", "Reddy", "Singh", "Kulkarni", "Joshi", "Mehta", "Nair",
    "Gupta", "Smith", "Johnson", "Brown", "Garcia", "Miller", "Davis", "Wilson", "Moore",
]
CITIES = [
    ("Pune", "Maharashtra", "West"), ("Mumbai", "Maharashtra", "West"),
    ("Bengaluru", "Karnataka", "South"), ("Chennai", "Tamil Nadu", "South"),
    ("Hyderabad", "Telangana", "South"), ("Delhi", "Delhi", "North"),
    ("Gurugram", "Haryana", "North"), ("Kolkata", "West Bengal", "East"),
    ("Ahmedabad", "Gujarat", "West"), ("Jaipur", "Rajasthan", "North"),
]
SEGMENTS = ["Bronze", "Silver", "Gold", "Platinum"]
SEGMENT_WEIGHTS = [0.45, 0.30, 0.18, 0.07]
CATEGORIES = {
    "Electronics": ["Mobiles", "Laptops", "Audio", "Wearables"],
    "Home & Kitchen": ["Cookware", "Appliances", "Furniture"],
    "Fashion": ["Men", "Women", "Footwear"],
    "Grocery": ["Staples", "Snacks", "Beverages"],
    "Beauty": ["Skincare", "Haircare", "Fragrance"],
}
BRANDS = ["Aurora", "Zenith", "Nimbus", "Veda", "Orbit", "Kairo", "Lumen", "Terra"]
PAYMENT_METHODS = ["UPI", "Credit Card", "Debit Card", "Cash", "Net Banking", "Wallet"]
CHANNELS = ["In-Store", "Online", "Mobile App"]
ORDER_STATUS = ["COMPLETED", "COMPLETED", "COMPLETED", "COMPLETED", "CANCELLED", "RETURNED"]


# --------------------------------------------------------------------------------------
# Dimension generators
# --------------------------------------------------------------------------------------
def make_stores(rng: np.random.Generator, n_stores: int) -> pd.DataFrame:
    rows = []
    for i in range(1, n_stores + 1):
        city, state, region = CITIES[(i - 1) % len(CITIES)]
        rows.append(
            {
                "store_id": f"S{i:03d}",
                "store_name": f"{city} Store {i}",
                "city": city,
                "state": state,
                "region": region,
                "store_type": rng.choice(["Flagship", "Standard", "Express"], p=[0.15, 0.6, 0.25]),
                "open_date": (date(2018, 1, 1) + timedelta(days=int(rng.integers(0, 2000)))).isoformat(),
            }
        )
    return pd.DataFrame(rows)


def make_products(rng: np.random.Generator, n_products: int) -> pd.DataFrame:
    rows = []
    cats = list(CATEGORIES.items())
    for i in range(1, n_products + 1):
        category, subs = cats[int(rng.integers(0, len(cats)))]
        sub = subs[int(rng.integers(0, len(subs)))]
        base = float(rng.lognormal(mean=6.0, sigma=0.9))
        list_price = round(max(49.0, base), 2)
        rows.append(
            {
                "product_id": f"P{i:05d}",
                "sku": f"SKU-{category[:3].upper()}-{i:05d}",
                "product_name": f"{rng.choice(BRANDS)} {sub} {i}",
                "category": category,
                "subcategory": sub,
                "brand": rng.choice(BRANDS),
                "unit_cost": round(list_price * float(rng.uniform(0.45, 0.8)), 2),
                "list_price": list_price,
            }
        )
    return pd.DataFrame(rows)


def make_customers(rng: np.random.Generator, n_customers: int, start: date) -> pd.DataFrame:
    rows = []
    for i in range(1, n_customers + 1):
        first = rng.choice(FIRST_NAMES)
        last = rng.choice(LAST_NAMES)
        city, state, _ = CITIES[int(rng.integers(0, len(CITIES)))]
        signup = start - timedelta(days=int(rng.integers(30, 1500)))
        rows.append(
            {
                "customer_id": f"C{i:06d}",
                "first_name": first,
                "last_name": last,
                "email": f"{first}.{last}{i}@example.com".lower(),
                "city": city,
                "state": state,
                "segment": rng.choice(SEGMENTS, p=SEGMENT_WEIGHTS),
                "signup_date": signup.isoformat(),
            }
        )
    return pd.DataFrame(rows)


def mutate_customers(rng: np.random.Generator, customers: pd.DataFrame, frac: float = 0.03) -> pd.DataFrame:
    """Return the subset of customers whose city and/or segment changed (SCD2 input)."""
    changed = customers.sample(frac=frac, random_state=int(rng.integers(0, 1_000_000))).copy()
    for idx in changed.index:
        if rng.random() < 0.6:
            city, state, _ = CITIES[int(rng.integers(0, len(CITIES)))]
            changed.at[idx, "city"], changed.at[idx, "state"] = city, state
        if rng.random() < 0.5:
            changed.at[idx, "segment"] = rng.choice(SEGMENTS, p=SEGMENT_WEIGHTS)
    return changed


# --------------------------------------------------------------------------------------
# Fact generators
# --------------------------------------------------------------------------------------
def make_daily_orders(
    rng: np.random.Generator,
    day: date,
    n_orders: int,
    customers: pd.DataFrame,
    products: pd.DataFrame,
    stores: pd.DataFrame,
    order_seq_start: int,
) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    # Weekend uplift + a mild monthly seasonality so dashboards look realistic.
    uplift = 1.25 if day.weekday() >= 5 else 1.0
    n = max(1, int(n_orders * uplift * float(rng.uniform(0.9, 1.1))))

    order_ids = [f"O{order_seq_start + k:09d}" for k in range(n)]
    hours = rng.choice(24, size=n, p=_hour_distribution())
    minutes = rng.integers(0, 60, size=n)
    order_ts = [datetime(day.year, day.month, day.day, int(h), int(m)) for h, m in zip(hours, minutes)]

    orders = pd.DataFrame(
        {
            "order_id": order_ids,
            "customer_id": rng.choice(customers["customer_id"].to_numpy(), size=n),
            "store_id": rng.choice(stores["store_id"].to_numpy(), size=n),
            "order_ts": [t.strftime("%Y-%m-%d %H:%M:%S") for t in order_ts],
            "status": rng.choice(ORDER_STATUS, size=n),
            "payment_method": rng.choice(PAYMENT_METHODS, size=n, p=[0.38, 0.2, 0.17, 0.1, 0.1, 0.05]),
            "channel": rng.choice(CHANNELS, size=n, p=[0.5, 0.3, 0.2]),
        }
    )

    # 1-5 lines per order (skewed towards small baskets)
    lines_per_order = rng.choice([1, 2, 3, 4, 5], size=n, p=[0.40, 0.30, 0.17, 0.09, 0.04])
    total_lines = int(lines_per_order.sum())
    prod_idx = rng.integers(0, len(products), size=total_lines)
    prod_sample = products.iloc[prod_idx].reset_index(drop=True)

    items = pd.DataFrame(
        {
            "order_item_id": [f"{oid}-{j}" for oid, c in zip(order_ids, lines_per_order) for j in range(1, c + 1)],
            "order_id": np.repeat(order_ids, lines_per_order),
            "product_id": prod_sample["product_id"].to_numpy(),
            "quantity": rng.choice([1, 2, 3, 4], size=total_lines, p=[0.7, 0.18, 0.08, 0.04]),
            "unit_price": prod_sample["list_price"].to_numpy(),
            "discount_pct": rng.choice([0, 5, 10, 15, 20], size=total_lines, p=[0.55, 0.15, 0.15, 0.1, 0.05]),
        }
    )
    return orders, items, order_seq_start + n


def _hour_distribution() -> np.ndarray:
    weights = np.array(
        [1, 1, 1, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9, 8, 7, 7, 8, 9, 10, 10, 8, 5, 3, 2], dtype=float
    )
    return weights / weights.sum()


# --------------------------------------------------------------------------------------
# Dirty-data injection
# --------------------------------------------------------------------------------------
def inject_dirty_orders(
    rng: np.random.Generator, orders: pd.DataFrame, day: date, rate: float = 0.02
) -> pd.DataFrame:
    orders = orders.copy()
    n = len(orders)
    k = max(1, int(n * rate))

    # 1) NULL customer ids
    orders.loc[rng.choice(n, size=k, replace=False), "customer_id"] = None
    # 2) future-dated orders
    future_idx = rng.choice(n, size=max(1, k // 2), replace=False)
    # Relative to the partition day (not wall-clock time) so output stays reproducible per seed.
    # ~10 years ahead so these rows stay "future-dated" no matter when the demo is run.
    orders.loc[future_idx, "order_ts"] = (day + timedelta(days=3650)).strftime("%Y-%m-%d 12:00:00")
    # 3) unparseable timestamps
    bad_idx = rng.choice(n, size=max(1, k // 3), replace=False)
    orders.loc[bad_idx, "order_ts"] = "31/02/not-a-date"
    # 4) casing / whitespace noise
    noisy_idx = rng.choice(n, size=k, replace=False)
    orders.loc[noisy_idx, "status"] = orders.loc[noisy_idx, "status"].str.lower().apply(lambda s: f" {s} ")
    orders.loc[noisy_idx, "channel"] = orders.loc[noisy_idx, "channel"].str.upper()
    # 5) duplicates (late redelivery of same business key)
    dups = orders.sample(n=k, random_state=int(rng.integers(0, 1_000_000)))
    return pd.concat([orders, dups], ignore_index=True)


def inject_dirty_items(rng: np.random.Generator, items: pd.DataFrame, rate: float = 0.02) -> pd.DataFrame:
    items = items.copy()
    n = len(items)
    k = max(1, int(n * rate))
    items.loc[rng.choice(n, size=k, replace=False), "quantity"] = -1  # negative qty
    items.loc[rng.choice(n, size=max(1, k // 2), replace=False), "quantity"] = 0
    items.loc[rng.choice(n, size=k, replace=False), "product_id"] = None
    items.loc[rng.choice(n, size=max(1, k // 2), replace=False), "discount_pct"] = 150  # impossible discount
    return items


# --------------------------------------------------------------------------------------
# IO
# --------------------------------------------------------------------------------------
def write_partition(df: pd.DataFrame, root: Path, entity: str, ingest_date: date) -> Path:
    folder = root / "landing" / entity / f"ingest_date={ingest_date.isoformat()}"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{entity}.csv"
    df.to_csv(path, index=False)
    return path


def generate(
    out: Path,
    start: date,
    days: int,
    n_customers: int,
    n_products: int,
    n_stores: int,
    orders_per_day: int,
    seed: int,
    dirty_rate: float,
) -> dict[str, int]:
    rng = np.random.default_rng(seed)
    stores = make_stores(rng, n_stores)
    products = make_products(rng, n_products)
    customers = make_customers(rng, n_customers, start)

    counts = {"customers": 0, "products": 0, "stores": 0, "orders": 0, "order_items": 0}

    # Day-1 snapshot of dimensions
    write_partition(customers, out, "customers", start)
    write_partition(products, out, "products", start)
    write_partition(stores, out, "stores", start)
    counts["customers"] += len(customers)
    counts["products"] += len(products)
    counts["stores"] += len(stores)

    seq = 1
    for d in range(days):
        day = start + timedelta(days=d)
        orders, items, seq = make_daily_orders(rng, day, orders_per_day, customers, products, stores, seq)
        if dirty_rate > 0:
            orders = inject_dirty_orders(rng, orders, day, dirty_rate)
            items = inject_dirty_items(rng, items, dirty_rate)
        write_partition(orders, out, "orders", day)
        write_partition(items, out, "order_items", day)
        counts["orders"] += len(orders)
        counts["order_items"] += len(items)

        # Weekly customer change feed -> drives SCD Type 2 in Silver
        if d > 0 and d % 7 == 0:
            changed = mutate_customers(rng, customers)
            customers.update(changed.set_index(changed.index))  # keep the in-memory master in sync
            write_partition(changed, out, "customers", day)
            counts["customers"] += len(changed)

    return counts


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path, default=Path("sample_output"))
    p.add_argument("--start-date", type=date.fromisoformat, default=date(2026, 1, 1))
    p.add_argument("--days", type=int, default=30)
    p.add_argument("--customers", type=int, default=5_000)
    p.add_argument("--products", type=int, default=400)
    p.add_argument("--stores", type=int, default=25)
    p.add_argument("--orders-per-day", type=int, default=800)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--dirty-rate", type=float, default=0.02, help="fraction of rows to corrupt (0 disables)")
    return p.parse_args()


def main() -> None:
    a = parse_args()
    counts = generate(
        a.out, a.start_date, a.days, a.customers, a.products, a.stores, a.orders_per_day, a.seed, a.dirty_rate
    )
    print(f"Landing zone written to {a.out.resolve() / 'landing'}")
    for k, v in counts.items():
        print(f"  {k:<12} {v:>10,} rows")


if __name__ == "__main__":
    main()
