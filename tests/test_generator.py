"""Tests for the synthetic data generator (pure pandas/numpy, no Spark needed)."""
import sys
from datetime import date
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "data_generator"))
import generate_data as gd  # noqa: E402


def _run(tmp_path, **overrides):
    kwargs = dict(
        out=tmp_path,
        start=date(2026, 1, 1),
        days=15,
        n_customers=200,
        n_products=40,
        n_stores=5,
        orders_per_day=60,
        seed=7,
        dirty_rate=0.03,
    )
    kwargs.update(overrides)
    return gd.generate(**kwargs)


def test_layout_matches_landing_convention(tmp_path):
    _run(tmp_path)
    for entity in ["customers", "products", "stores", "orders", "order_items"]:
        assert (tmp_path / "landing" / entity).is_dir()
    assert (tmp_path / "landing" / "orders" / "ingest_date=2026-01-01" / "orders.csv").exists()
    assert (tmp_path / "landing" / "orders" / "ingest_date=2026-01-15" / "orders.csv").exists()


def test_deterministic_for_same_seed(tmp_path):
    a, b = tmp_path / "a", tmp_path / "b"
    _run(a)
    _run(b)
    fa = pd.read_csv(a / "landing" / "orders" / "ingest_date=2026-01-03" / "orders.csv")
    fb = pd.read_csv(b / "landing" / "orders" / "ingest_date=2026-01-03" / "orders.csv")
    pd.testing.assert_frame_equal(fa, fb)


def test_dirty_data_is_injected(tmp_path):
    _run(tmp_path, dirty_rate=0.05)
    orders = pd.read_csv(tmp_path / "landing" / "orders" / "ingest_date=2026-01-02" / "orders.csv")
    items = pd.read_csv(tmp_path / "landing" / "order_items" / "ingest_date=2026-01-02" / "order_items.csv")
    assert orders["order_id"].duplicated().any(), "expected duplicate orders"
    assert orders["customer_id"].isna().any(), "expected NULL customer ids"
    assert (items["quantity"] <= 0).any(), "expected non-positive quantities"
    assert items["product_id"].isna().any(), "expected NULL product ids"


def test_clean_mode_has_no_defects(tmp_path):
    _run(tmp_path, dirty_rate=0.0)
    orders = pd.read_csv(tmp_path / "landing" / "orders" / "ingest_date=2026-01-02" / "orders.csv")
    items = pd.read_csv(tmp_path / "landing" / "order_items" / "ingest_date=2026-01-02" / "order_items.csv")
    assert not orders["order_id"].duplicated().any()
    assert orders["customer_id"].notna().all()
    assert (items["quantity"] > 0).all()
    assert items["product_id"].notna().all()


def test_items_reference_existing_orders(tmp_path):
    _run(tmp_path, dirty_rate=0.0)
    orders = pd.read_csv(tmp_path / "landing" / "orders" / "ingest_date=2026-01-05" / "orders.csv")
    items = pd.read_csv(tmp_path / "landing" / "order_items" / "ingest_date=2026-01-05" / "order_items.csv")
    assert set(items["order_id"]).issubset(set(orders["order_id"]))


def test_customer_change_feed_exists_weekly(tmp_path):
    _run(tmp_path)
    assert (tmp_path / "landing" / "customers" / "ingest_date=2026-01-08" / "customers.csv").exists()
    assert (tmp_path / "landing" / "customers" / "ingest_date=2026-01-15" / "customers.csv").exists()
    assert not (tmp_path / "landing" / "customers" / "ingest_date=2026-01-05").exists()
