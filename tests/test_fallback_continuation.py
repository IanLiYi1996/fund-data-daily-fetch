"""Actual entrypoint regressions for the 2026-12-01 budget cutoff."""
from datetime import date
import importlib.util
from pathlib import Path
from unittest.mock import Mock

import boto3
from botocore.exceptions import ClientError
from moto import mock_aws
import pandas as pd
import pytest


TARGET = date(2026, 12, 1)


@pytest.fixture
def fb(monkeypatch):
    monkeypatch.setenv("WAREHOUSE_PATH", "s3://fallback-test/warehouse/")
    monkeypatch.setenv("S3_BUCKET", "fallback-test")
    path = Path(__file__).parents[1] / "lambda/fund-fallback-fetcher/handler.py"
    spec = importlib.util.spec_from_file_location("fallback_budget_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def universe():
    return pd.DataFrame([
        {"fund_code": "000001", "fund_name": "Cash", "fund_type": "货币型"},
        {"fund_code": "000002", "fund_name": "No recent disclosure", "fund_type": ""},
        {"fund_code": "031836", "fund_name": "New T", "fund_type": ""},
        {"fund_code": "032103", "fund_name": "Other T", "fund_type": ""},
        {"fund_code": "000010", "fund_name": "FOF", "fund_type": "FOF"},
    ])


def test_recent_reporters_are_before_empty_probes_and_fof_stays_first(fb):
    names = universe()
    existing = {("031836", TARGET), ("032103", TARGET)}
    ordered = fb._priority_candidates(names, existing, TARGET)
    assert list(ordered.fund_code[:3]) == ["000010", "031836", "032103"]
    assert set(ordered.fund_code) == set(names.fund_code)


def test_runtime_files_are_packaged_for_lambda_non_root_user():
    directory = Path(__file__).parents[1] / "lambda/fund-fallback-fetcher"
    hotfix = (directory / "Dockerfile.budget-hotfix").read_text()
    assert "COPY --chmod=0644 shared/fallback_run.py" in hotfix
    assert "COPY --chmod=0644 fund-fallback-fetcher/handler.py" in hotfix
    assert "chmod -R a+rX /var/task/shared" in (directory / "Dockerfile").read_text()


@mock_aws
def test_money_check_is_not_starved_by_an_exhausted_gap_budget(fb, monkeypatch):
    boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="fallback-test")
    names = universe()
    monkeypatch.setattr(fb, "load_catalog", lambda *a, **k: Mock())
    monkeypatch.setattr(fb, "_latest_fund_names", lambda c: names)
    monkeypatch.setattr(fb, "_existing_pairs", lambda *a: set())
    monkeypatch.setattr(fb, "_get_missing_universe", lambda *a, **k: names.iloc[[1]])
    monkeypatch.setattr(fb, "IcebergWriter", lambda **k: Mock())
    order = []
    exhausted = [False]

    class Budget:
        def __init__(self, *a, **k):
            pass
        def expired(self):
            return exhausted[0]
        def remaining(self):
            return 0 if exhausted[0] else 810

    def verify(*a, **k):
        order.append("money")
        if k.get("on_progress"):
            k["on_progress"](["000001"], {
                "checked": 1, "added": 0, "corrected": 0, "errors": 0,
            })
        return {"checked": 1, "complete": True, "pending": 0, "errors": 0}

    def fill(*a, **k):
        order.append("gap")
        exhausted[0] = True

    monkeypatch.setattr(fb, "_Budget", Budget)
    monkeypatch.setattr(fb, "_verify_money_funds", verify)
    monkeypatch.setattr(fb, "_fill_gaps", fill)
    out = fb.lambda_handler({"trade_date": str(TARGET), "run_id": "budget-regression"}, None)
    assert order == ["money", "gap"]
    assert out["money_verify"]["complete"] is True
    assert out["pending"] == 1
    assert out["continuation"]["checkpoint_key"]


def setup_world(fb, monkeypatch):
    names = universe().iloc[:4].copy()
    held = [
        {"fund_code": code, "trade_date": TARGET, "unit_nav": nav,
         "ingested_at": pd.Timestamp("2026-12-01T17:00:00")}
        for code, nav in [("000001", 0.3), ("031836", 0.8999), ("032103", 1.1199)]
    ]
    held.append({
        "fund_code": "000001", "trade_date": date(2026, 11, 25),
        "unit_nav": 0.31, "ingested_at": pd.Timestamp("2026-11-25T17:00:00"),
    })
    calls = []
    table = Mock()
    table.scan.return_value.to_arrow.return_value.to_pandas.side_effect = lambda: pd.DataFrame(held)
    catalog = Mock()
    catalog.load_table.return_value = table
    monkeypatch.setattr(fb, "load_catalog", lambda *a, **k: catalog)
    monkeypatch.setattr(fb, "_latest_fund_names", lambda c: names)
    monkeypatch.setattr(fb, "_existing_pairs", lambda *a: {
        (row["fund_code"], row["trade_date"]) for row in held
    })
    writer = Mock()
    def write(table, frame, **kwargs):
        held.extend(frame.assign(
            ingested_at=pd.Timestamp("2026-12-02T02:00:00"),
        ).to_dict("records"))
        return {"rows_appended": len(frame)}
    writer.write.side_effect = write
    monkeypatch.setattr(fb, "IcebergWriter", lambda **k: writer)
    def fetch(item, lo, hi):
        code, name = item
        calls.append(code)
        values = {
            "000001": [(TARGET, 0.3)],
            "031836": [(date(2026, 11, 30), 0.907), (TARGET, 0.8999)],
            "032103": [(date(2026, 11, 30), 1.119), (TARGET, 1.1199)],
        }.get(code, [])
        if not values:
            return code, None, "empty"
        return code, pd.DataFrame([
            {"fund_code": code, "fund_name": name, "trade_date": day,
             "unit_nav": nav, "accum_nav": nav, "daily_return_pct": 0.0,
             "subscription_status": "", "redemption_status": ""}
            for day, nav in values
        ]), None
    monkeypatch.setattr(fb, "_fetch_one", fetch)
    monkeypatch.setattr(fb, "_fetch_batches", lambda items, lo, hi, budget: iter([
        [fb._fetch_one(item, lo, hi) for item in items],
    ]))
    return held, calls, writer


@mock_aws
def test_resume_uses_exact_remainder_and_duplicate_calls_are_cached(fb, monkeypatch):
    boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="fallback-test")
    held, calls, writer = setup_world(fb, monkeypatch)
    normal_batches = fb._fetch_batches
    def partial(items, lo, hi, budget):
        if items and items[0][0] != "000001":
            items = items[:1]
        return normal_batches(items, lo, hi, budget)
    monkeypatch.setattr(fb, "_fetch_batches", partial)
    event = {"trade_date": str(TARGET), "run_id": "resume-test"}
    first = fb.lambda_handler(event, None)
    assert first["pending"] == 2 and first["attempted"] == 1
    assert first["money_verify"]["complete"] is True
    assert calls[:2] == ["000001", "031836"]
    count = len(calls)
    assert fb.lambda_handler(event, None) == first
    assert len(calls) == count
    monkeypatch.setattr(fb, "_fetch_batches", normal_batches)
    last = fb.lambda_handler(first["continuation"], None)
    assert last["success"] and last["pending"] == 0
    assert last["attempted"] == 3 and last["rows_appended"] == 2
    assert calls.count("000001") == 1 and calls.count("031836") == 1
    count = len(calls)
    assert fb.lambda_handler(first["continuation"], None) == last
    assert len(calls) == count
    assert len({(r["fund_code"], r["trade_date"]) for r in held}) == len(held)


@mock_aws
def test_transient_error_is_retried_boundedly_and_not_hidden(fb, monkeypatch):
    boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="fallback-test")
    _, _, _ = setup_world(fb, monkeypatch)
    normal_fetch = fb._fetch_one
    first_failure = [True]
    def fetch(item, lo, hi):
        if item[0] == "031836" and first_failure[0]:
            first_failure[0] = False
            return item[0], None, "ReadTimeout: transient"
        return normal_fetch(item, lo, hi)
    monkeypatch.setattr(fb, "_fetch_one", fetch)
    first = fb.lambda_handler({"trade_date": str(TARGET), "run_id": "transient"}, None)
    assert first["errors"] == 1 and first["pending"] == 1 and not first["success"]
    last = fb.lambda_handler(first["continuation"], None)
    assert last["success"] and last["errors"] == 0 and last["probe_errors"] == 1


@mock_aws
def test_http_failure_is_not_blindly_retried_or_reported_green(fb, monkeypatch):
    boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="fallback-test")
    setup_world(fb, monkeypatch)
    normal_fetch = fb._fetch_one
    monkeypatch.setattr(fb, "_fetch_one", lambda item, lo, hi: (
        (item[0], None, "HTTPError: 429 retry later") if item[0] == "031836"
        else normal_fetch(item, lo, hi)
    ))
    out = fb.lambda_handler({"trade_date": str(TARGET), "run_id": "http"}, None)
    assert not out["success"] and out["errors"] == 1
    assert "continuation" not in out


@mock_aws
def test_no_progress_is_capped_at_four_rounds(fb, monkeypatch):
    boto3.client("s3", region_name="us-east-1").create_bucket(Bucket="fallback-test")
    setup_world(fb, monkeypatch)
    monkeypatch.setattr(fb, "_fetch_batches", lambda *a: iter([]))
    out = fb.lambda_handler({"trade_date": str(TARGET), "run_id": "no-progress"}, None)
    for _ in range(3):
        out = fb.lambda_handler(out["continuation"], None)
    assert out["round"] == 4 and not out["success"]
    assert "continuation" not in out and "limit" in out["error"]
    assert out["pending"] == 3 and out["money_verify"]["pending"] == 1


@mock_aws
def test_checkpoint_tampering_and_busy_input_fail_closed(fb, monkeypatch):
    from shared.fallback_run import Store
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket="fallback-test")
    store = Store()
    reference = store.save({"value": 1})
    s3.put_object(Bucket="fallback-test", Key=reference["checkpoint_key"], Body=b"{}")
    with pytest.raises(ValueError, match="digest"):
        store.load(reference)
    with pytest.raises(ValueError, match="namespace"):
        store.load({"checkpoint_key": "unrelated/key", "checkpoint_sha256": ""})
    store.take({"run_id": "busy"})
    with pytest.raises(RuntimeError, match="running"):
        store.take({"run_id": "busy"})
