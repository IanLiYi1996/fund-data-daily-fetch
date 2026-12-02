from datetime import date
import importlib.util
from pathlib import Path

import pandas as pd
import pytest


path = Path(__file__).parents[1] / "scripts/repair_fallback_20261202.py"
spec = importlib.util.spec_from_file_location("fallback_repair_acceptance", path)
repair = importlib.util.module_from_spec(spec)
spec.loader.exec_module(repair)


def row(code, nav, accum=None):
    return {"fund_code": code, "trade_date": date(2026, 11, 30), "unit_nav": nav,
            "accum_nav": accum, "daily_return_pct": None, "fund_name": code}


def test_only_audited_additions_and_corrections_allowed():
    before = pd.DataFrame([row("000001", 1.23), row("000002", 0.8)])
    after = pd.DataFrame([row("000001", 1.23), row("000002", 0.9), row("031836", 0.907)])
    audited = [row("000002", 0.9), row("031836", 0.907)]
    for record in audited:
        record["trade_date"] = str(record["trade_date"])
    stats = repair.verify_preservation(before, after, [{"rows": audited}], "2026-11")
    assert stats["added"] == 1 and stats["audited_keys"] == 2
    wrong = after.copy()
    wrong.loc[0, "unit_nav"] = 1.24
    with pytest.raises(AssertionError):
        repair.verify_preservation(before, wrong, [{"rows": audited}], "2026-11")
    wrong = after.copy()
    wrong.loc[2, "unit_nav"] = 0.908
    with pytest.raises(RuntimeError, match="audited"):
        repair.verify_preservation(before, wrong, [{"rows": audited}], "2026-11")


def test_missing_or_extra_keys_fail_closed():
    before = pd.DataFrame([row("000001", 1.23)])
    with pytest.raises(RuntimeError, match="disappeared"):
        repair.verify_preservation(before, pd.DataFrame([row("000002", 1.23)]),
                                   [], "2026-11")
    with pytest.raises(RuntimeError, match="New consumer"):
        repair.verify_preservation(before, pd.DataFrame([
            row("000001", 1.23), row("999999", 1.23),
        ]), [], "2026-11")


def test_untouched_month_has_no_audited_changes():
    before = pd.DataFrame([dict(row("031836", 0.8999), trade_date=date(2026, 12, 1))])
    audit = {"rows": [dict(row("031836", 0.907), trade_date="2026-11-30")]}
    stats = repair.verify_preservation(before, before.copy(), [audit], "2026-12")
    assert stats["added"] == stats["audited_keys"] == 0
    wrong = before.copy()
    wrong.loc[0, "unit_nav"] = 0.9
    with pytest.raises(AssertionError):
        repair.verify_preservation(before, wrong, [audit], "2026-12")
