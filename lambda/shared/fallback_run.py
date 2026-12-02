"""Bounded, durable orchestration for the fund fallback's existing primitives.

Checkpoint references, not fund lists, cross Step Functions payloads. Checkpoints
are immutable and hash-checked. A conditional per-input lease caches responses
so service retries cannot concurrently repeat a committed round.
"""
from __future__ import annotations

import hashlib
import json
import os
import time
from datetime import date, timedelta
from uuid import uuid4

import boto3
import pandas as pd
from botocore.exceptions import ClientError


MAX_ROUNDS = 4


class Store:
    def __init__(self):
        self.bucket = os.environ["S3_BUCKET"]
        self.prefix = os.environ.get("S3_PREFIX", "fund-data-pipeline/") + "_fallback_runs/"
        self.s3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-1"))

    def take(self, event):
        raw = json.dumps(event, sort_keys=True).encode()
        key = self.prefix + "leases/" + hashlib.sha256(raw).hexdigest() + ".json"
        try:
            self.s3.put_object(
                Bucket=self.bucket, Key=key, Body=b'{"in_progress":true}',
                ContentType="application/json", IfNoneMatch="*",
            )
        except ClientError as error:
            if error.response["Error"]["Code"] not in (
                "PreconditionFailed", "ConditionalRequestConflict", "412", "409",
            ):
                raise
            previous = json.loads(self.s3.get_object(
                Bucket=self.bucket, Key=key,
            )["Body"].read())
            if "result" not in previous:
                raise RuntimeError("This input is already running or requires recovery")
            return None, previous["result"]
        return key, None

    def finish(self, key, result):
        self.s3.put_object(
            Bucket=self.bucket, Key=key,
            Body=json.dumps({"result": result}, allow_nan=False).encode(),
            ContentType="application/json",
        )

    def save(self, value):
        raw = json.dumps(value, ensure_ascii=False, allow_nan=False).encode()
        key = self.prefix + "checkpoints/" + uuid4().hex + ".json"
        self.s3.put_object(
            Bucket=self.bucket, Key=key, Body=raw, ContentType="application/json",
            IfNoneMatch="*",
        )
        return {"checkpoint_key": key, "checkpoint_sha256": hashlib.sha256(raw).hexdigest()}

    def load(self, reference):
        key = reference["checkpoint_key"]
        if not key.startswith(self.prefix + "checkpoints/"):
            raise ValueError("Checkpoint is outside the fallback namespace")
        raw = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        if hashlib.sha256(raw).hexdigest() != reference["checkpoint_sha256"]:
            raise ValueError("Checkpoint digest mismatch")
        return json.loads(raw)


def initial_state(event, g, catalog, store):
    end = (date.fromisoformat(event["trade_date"]) if event.get("trade_date")
           else g["_latest_loaded_date"](catalog) or date.today())
    lookback = int(event.get("lookback_days", os.environ.get("FALLBACK_LOOKBACK_DAYS", "14")))
    if end > date.today() or not 1 <= lookback <= 31:
        raise ValueError("Invalid target date or lookback window")
    start = end - timedelta(days=lookback)
    names = g["_latest_fund_names"](catalog)
    existing = g["_existing_pairs"](catalog, start, end)
    if "fund_codes" in event:
        codes = event["fund_codes"]
        if not isinstance(codes, list) or not all(isinstance(c, str) for c in codes):
            raise ValueError("fund_codes must be a list of codes")
        if set(codes) - set(names.fund_code):
            raise ValueError("Requested code is absent from current membership")
        missing = names[names.fund_code.isin(codes)].copy()
    else:
        missing = g["_get_missing_universe"](
            catalog, end, start, names=names, existing=existing,
        )
    missing = g["_priority_candidates"](missing, existing, end)
    money = names[names.fund_type.fillna("").str.startswith("货币型")]
    if not g["VERIFY_MONEY_FUNDS"] or not event.get("verify_money_funds", True):
        money = money.iloc[:0]
    needed = set(missing.fund_code) | set(money.fund_code)
    records = json.loads(names.loc[
        names.fund_code.isin(needed), ["fund_code", "fund_name", "fund_type"],
    ].to_json(orient="records", force_ascii=False))
    state = {
        "version": 1, "run_id": event["run_id"], "target": str(end),
        "lookback": lookback, "round": 0,
        "names_ref": store.save({"names": records}),
        "gap_pending": list(missing.fund_code), "money_pending": list(money.fund_code),
        "missing": len(missing), "attempted": 0, "rows_appended": 0,
        "errors": 0, "empty": 0, "quarantined_reit_rows": 0,
        "money": {"checked": 0, "added": 0, "corrected": 0, "errors": 0},
        "money_total": len(money), "probe_errors": 0, "source_errors": {},
        "recovered": [], "changed_months": [], "audits": [],
    }
    return state


def run(event, context, g, *, store=None):
    started = time.monotonic()
    event = dict(event)
    event.setdefault("run_id", getattr(context, "aws_request_id", None) or uuid4().hex)
    out = {
        "statusCode": 200, "downloader": "fund-fallback", "success": False,
        "complete": False, "pending": 0, "errors": 0,
        "money_verify": {"complete": False, "checked": 0, "pending": 0, "errors": 0},
    }
    lease = None
    original_commit = None
    reference = None
    state = None
    try:
        store = store or Store()
        lease, cached = store.take(event)
        if cached is not None:
            return cached
        budget = g["_Budget"](context)
        if budget.expired():
            raise RuntimeError("Insufficient time to start fallback")
        catalog = g["load_catalog"]("glue", **{
            "type": "glue", "glue.region": g["REGION"], "warehouse": g["WAREHOUSE"],
        })
        state = (store.load(event) if event.get("checkpoint_key")
                 else initial_state(event, g, catalog, store))
        if state["version"] != 1 or state["run_id"] != event["run_id"]:
            raise ValueError("Checkpoint run identity mismatch")
        end = date.fromisoformat(state["target"])
        if end > date.today() or not 1 <= state["lookback"] <= 31:
            raise ValueError("Checkpoint date/window is invalid")
        if state["round"] >= MAX_ROUNDS:
            raise RuntimeError("Continuation round limit reached")
        state["round"] += 1
        start = end - timedelta(days=state["lookback"])
        records = store.load(state["names_ref"])["names"]
        names = pd.DataFrame(records, columns=["fund_code", "fund_name", "fund_type"])
        if set(state["gap_pending"] + state["money_pending"]) - set(names.fund_code):
            raise ValueError("Checkpoint membership is incomplete")
        reference = store.save(state)
        writer = g["IcebergWriter"](
            catalog=catalog, database=g["DATABASE"], warehouse=g["WAREHOUSE"],
            subprocess_mode=False,
        )
        original_commit = g["_commit"]
        phase = ["money"]

        def audited_commit(writer, frame, target):
            audit = store.save({
                "kind": phase[0],
                "rows": json.loads(frame.to_json(orient="records", date_format="iso")),
            })
            written = original_commit(writer, frame, target)
            state["audits"].append(audit)
            state["changed_months"] = sorted(set(state["changed_months"]) | {
                str(day)[:7] for day in frame.trade_date
            })
            if phase[0] == "gap":
                state["recovered"] = sorted(set(state["recovered"]) | set(frame.fund_code))
            return written

        g["_commit"] = audited_commit

        def progress(kind, codes, delta, failures=None):
            nonlocal reference
            field = kind + "_pending"
            done = set(codes)
            if not done.issubset(state[field]):
                raise RuntimeError("Unexpected or duplicate completed code")
            state[field] = [code for code in state[field] if code not in done]
            failures = failures or {}
            if len(failures) != delta.get("errors", 0):
                raise RuntimeError("Incomplete per-code source-error accounting")
            for code in codes:
                state["source_errors"].pop(kind + ":" + code, None)
            for code, error in failures.items():
                state["source_errors"][kind + ":" + code] = error
                # Retry transport failures only, on another bounded round.
                # HTTP limits and parser errors stay visible, not retried blindly.
                if error.startswith(("ReadTimeout:", "ConnectTimeout:", "ConnectionError:")):
                    state[field].append(code)
            state["probe_errors"] += delta.get("errors", 0)
            totals = state["money"] if kind == "money" else state
            for key, amount in delta.items():
                if key != "errors":
                    totals[key] += amount
            state["errors"] = sum(k.startswith("gap:") for k in state["source_errors"])
            state["money"]["errors"] = sum(
                k.startswith("money:") for k in state["source_errors"]
            )
            reference = store.save(state)

        # A dedicated first phase cannot be starved by thousands of empty probes.
        money_names = names[names.fund_code.isin(state["money_pending"])]
        if not money_names.empty:
            g["_verify_money_funds"](
                catalog, end, writer, names=money_names,
                budget=g["_Budget"](context, min(
                    g["MONEY_VERIFY_BUDGET_SECONDS"], budget.remaining(),
                )),
                on_progress=lambda codes, delta, failures=None: progress(
                    "money", codes, delta, failures,
                ),
            )
        phase[0] = "gap"
        if state["gap_pending"] and not budget.expired():
            ordered = names.set_index("fund_code").loc[state["gap_pending"]].reset_index()
            existing = g["_existing_pairs"](catalog, start, end)
            summary = {
                "attempted": 0, "errors": 0, "empty": 0, "rows_appended": 0,
                "quarantined_reit_rows": 0, "pending": len(ordered), "fetched": 0,
            }
            g["_fill_gaps"](
                ordered, existing, writer, start, end, budget, summary,
                on_progress=lambda codes, delta, failures=None: progress(
                    "gap", codes, delta, failures,
                ),
            )
        reference = store.save(state)
        complete = not state["gap_pending"] and not state["money_pending"]
        out.update({
            "run_id": state["run_id"], "round": state["round"],
            "target_date": state["target"], "missing": state["missing"],
            "attempted": state["attempted"], "pending": len(state["gap_pending"]),
            "rows_appended": state["rows_appended"], "fetched": len(state["recovered"]),
            "errors": state["errors"], "empty": state["empty"],
            "quarantined_reit_rows": state["quarantined_reit_rows"],
            "money_verify": dict(state["money"], complete=not state["money_pending"],
                                 pending=len(state["money_pending"]),
                                 total=state["money_total"]),
            "probe_errors": state["probe_errors"],
            "changed_months": state["changed_months"], "complete": complete,
            "success": complete and not state["errors"] and not state["money"]["errors"],
            **reference,
        })
        if not complete:
            if state["round"] < MAX_ROUNDS:
                out["continuation"] = dict(reference, run_id=state["run_id"])
            else:
                out["error"] = "Continuation limit reached; exact pending codes retained"
    except Exception as error:
        out["error"] = f"{type(error).__name__}: {error}"
        if state is not None:
            out.update({
                "pending": len(state["gap_pending"]), "errors": state["errors"],
                "money_verify": dict(state["money"], complete=not state["money_pending"],
                                     pending=len(state["money_pending"])),
            })
        if reference:
            out.update(reference)
        g["logger"].exception("Fallback round failed; committed checkpoints retained")
    finally:
        if original_commit is not None:
            g["_commit"] = original_commit
    out["elapsed_seconds"] = round(time.monotonic() - started, 2)
    if lease:
        store.finish(lease, out)
    g["logger"].info("Fallback summary: %s", json.dumps(out, ensure_ascii=False))
    return out
