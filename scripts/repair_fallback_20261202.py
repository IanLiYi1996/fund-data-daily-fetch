"""Scoped rollout and recovery for the interrupted Dec-01 fallback.

Default is read-only. Apply phases require the approved pre-repair snapshot.
Backups precede mutations; only the fallback function and its own workflow
states change. No IAM, full-stack deploy, monitor, or full-universe collection.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import io
import json
import os
from datetime import date, timedelta
from pathlib import Path
import sys
from uuid import uuid4

import boto3
from botocore.config import Config
import pandas as pd
import pyarrow.parquet as pq
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual, LessThanOrEqual

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "lambda"))
sys.path.insert(0, str(ROOT / "scripts"))
from fallback_workflow import patch_workflow, fund_states
ACCOUNT = "463470973226"
REGION = "us-east-1"
BUCKET = f"fund-data-pipeline-{ACCOUNT}-{REGION}"
PREFIX = "fund-data-pipeline/_repairs/2026-12-02-fallback-budget/"
FN = "FundDataFetchStack-FundFallbackLambda82226D2E-dt1F6pJ1tsdM"
FN_ARN = f"arn:aws:lambda:{REGION}:{ACCOUNT}:function:{FN}"
EXPORT = "FundDataFetchStack-ExportFundHistoryLambda4F255537-P4Y7z0yGykTd"
WORKFLOW = f"arn:aws:states:{REGION}:{ACCOUNT}:stateMachine:FundDataCollectionWorkflow"
REPO = f"{ACCOUNT}.dkr.ecr.{REGION}.amazonaws.com/cdk-hnb659fds-container-assets-{ACCOUNT}-{REGION}"
OLD_IMAGE = REPO + "@sha256:b7a3bc1e8ee86eae9ef9d2be072093f8c356c2272a504c2d85c313b28e93cbcf"
TARGET = date(2026, 12, 1)


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, default=str).encode()).hexdigest()


def export_key(month):
    return f"fund-data-pipeline/fund_history/trade_month={month}/part-0.parquet"


def frame(raw):
    return pq.ParquetFile(io.BytesIO(raw)).read(use_threads=False).to_pandas()


def verify_preservation(before, after, audits, month):
    keys = ["fund_code", "trade_date"]
    if before.duplicated(keys).any() or after.duplicated(keys).any():
        raise RuntimeError("Duplicate consumer keys")
    old = before.set_index(keys).sort_index()
    new = after.set_index(keys).sort_index()
    expected = {}
    for audit in audits:
        for row in audit["rows"]:
            day = pd.Timestamp(row["trade_date"]).date()
            if str(day)[:7] == month:
                expected[(row["fund_code"], day)] = row
    allowed = set(expected)
    if not old.index.isin(new.index).all():
        raise RuntimeError("An original consumer key disappeared")
    extra = set(new.index) - set(old.index)
    if extra != allowed - set(old.index):
        raise RuntimeError("New consumer keys differ from the source-write audits")
    untouched = [key for key in old.index if key not in allowed]
    pd.testing.assert_frame_equal(old.loc[untouched], new.loc[untouched], check_exact=True)
    for key, source in expected.items():
        for field in ("unit_nav", "accum_nav", "daily_return_pct"):
            expected_value, actual = source.get(field), new.loc[key, field]
            if pd.isna(expected_value) and pd.isna(actual):
                continue
            if pd.isna(expected_value) or pd.isna(actual) or abs(float(actual) - float(expected_value)) > 1e-10:
                raise RuntimeError(f"Export differs from audited source: {key} {field}")
    return {"original_rows": len(old), "rows": len(new), "added": len(extra),
            "audited_keys": len(allowed), "all_unaudited_original_values_preserved": True}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=("plan", "deploy", "repair", "export"), default="plan")
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--snapshot")
    parser.add_argument("--image")
    args = parser.parse_args()
    session = boto3.Session(region_name=REGION)
    if session.client("sts").get_caller_identity()["Account"] != ACCOUNT:
        raise RuntimeError("Wrong AWS account")
    s3, sfn, lam = (session.client(service) for service in ("s3", "stepfunctions", "lambda"))
    function = lam.get_function(FunctionName=FN)
    env = function["Configuration"]["Environment"]["Variables"]
    credentials = session.get_credentials().get_frozen_credentials()
    catalog = load_catalog("glue", **{
        "type": "glue", "glue.region": REGION, "warehouse": env["WAREHOUSE_PATH"],
        "s3.region": REGION, "s3.access-key-id": credentials.access_key,
        "s3.secret-access-key": credentials.secret_key, "s3.session-token": credentials.token,
    })
    table = catalog.load_table(("fund_data_lake", "fund_daily"))
    snapshot = str(table.current_snapshot().snapshot_id)
    prefix = PREFIX + (args.snapshot or snapshot) + "/"

    def save(name, data):
        s3.put_object(Bucket=BUCKET, Key=prefix + name,
                      Body=json.dumps(data, ensure_ascii=False, default=str).encode(),
                      ContentType="application/json")

    def load(name):
        return json.loads(s3.get_object(Bucket=BUCKET, Key=prefix + name)["Body"].read())

    def idle():
        if sfn.list_executions(stateMachineArn=WORKFLOW, statusFilter="RUNNING")["executions"]:
            raise RuntimeError("Collection is running; do not race its writers")

    if args.phase in ("plan", "deploy"):
        os.environ["WAREHOUSE_PATH"] = env["WAREHOUSE_PATH"]
        spec = importlib.util.spec_from_file_location(
            "repair_fallback_handler", ROOT / "lambda/fund-fallback-fetcher/handler.py",
        )
        fb = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(fb)
        names = catalog.load_table(("fund_data_lake", "fund_name")).scan(
            row_filter=EqualTo("snapshot_date", TARGET),
            selected_fields=("fund_code", "fund_name", "fund_type"),
        ).to_arrow().to_pandas().drop_duplicates("fund_code", keep="last").reset_index(drop=True)
        old = table.scan(
            snapshot_id=9145463608245417,
            row_filter=And(GreaterThanOrEqual("trade_date", TARGET - timedelta(days=14)),
                           LessThanOrEqual("trade_date", TARGET)),
            selected_fields=("fund_code", "trade_date", "unit_nav"),
        ).to_arrow()
        pairs = {(c, d) for c, d, v in zip(
            old["fund_code"].to_pylist(), old["trade_date"].to_pylist(),
            old["unit_nav"].to_pylist(),
        ) if v is not None}
        missing = fb._get_missing_universe(
            catalog, TARGET, TARGET - timedelta(days=14),
            names=names, existing=pairs,
        )
        priority = missing.fund_type.fillna("").str.startswith("FOF")
        ordered = pd.concat([missing[priority], missing[~priority]]).reset_index(drop=True)
        if len(ordered) != 8287 or int(priority.sum()) != 1377:
            raise RuntimeError("Original candidate replay differs; stop before repair")
        codes = list(ordered.fund_code.iloc[8064:])  # last partial batch + exact untouched batches
        if len(codes) != 223 or not {"031836", "032103"}.issubset(codes):
            raise RuntimeError("Unexpected repair scope")
        plan = {
            "snapshot": snapshot, "metadata": table.metadata_location,
            "repair_codes": codes, "reported_pending": 198, "safe_reprobe": len(codes),
            "consumer_versions": {month: s3.head_object(
                Bucket=BUCKET, Key=export_key(month),
            )["VersionId"] for month in ("2026-11", "2026-12")},
            "image": function["Code"]["ResolvedImageUri"],
        }
        print(json.dumps({k: v for k, v in plan.items() if k != "repair_codes"},
                         ensure_ascii=False), flush=True)
        if args.phase == "plan" or not args.apply:
            return
        if not args.snapshot or snapshot != args.snapshot:
            raise RuntimeError("Pre-repair snapshot differs from the approved plan")
        if not args.image or not args.image.startswith(REPO + "@sha256:") or args.image == OLD_IMAGE:
            raise ValueError("An immutable new fallback image is required")
        if function["Code"]["ResolvedImageUri"] != OLD_IMAGE:
            raise RuntimeError("Running fallback image drifted")
        idle()
        before_workflow = sfn.describe_state_machine(stateMachineArn=WORKFLOW)
        before_definition = json.loads(before_workflow["definition"])
        already_patched = "FundFallbackContinueChoice" in fund_states(before_definition)
        if already_patched:
            definition = patch_workflow(load("workflow-before.json"), FN_ARN)
            if definition != before_definition:
                raise RuntimeError("Existing continuation graph differs from the recorded rollout")
            original_plan = load("plan.json")
            if any(plan[key] != original_plan[key] for key in (
                "snapshot", "repair_codes", "consumer_versions",
            )):
                raise RuntimeError("Backup state changed after packaging rollback")
        else:
            definition = patch_workflow(before_definition, FN_ARN)
        validation = sfn.validate_state_machine_definition(
            definition=json.dumps(definition), type="STANDARD",
        )
        if validation["result"] != "OK":
            raise RuntimeError(f"Invalid continuation workflow: {validation}")
        if not already_patched:
            save("plan.json", plan)
            save("workflow-before.json", before_definition)
        safe_config = {k: function["Configuration"].get(k) for k in (
            "Role", "MemorySize", "Timeout", "Architectures", "VpcConfig",
            "LoggingConfig", "TracingConfig", "KMSKeyArn", "EphemeralStorage",
        )}
        save("lambda-after-rollback.json" if already_patched else "lambda-before.json", dict(
            safe_config, image=OLD_IMAGE,
            environment_sha256=digest(env), revision=function["Configuration"]["RevisionId"],
        ))
        for month, version in plan["consumer_versions"].items():
            if already_patched:
                if s3.head_object(Bucket=BUCKET, Key=export_key(month))["VersionId"] != version:
                    raise RuntimeError("Consumer changed after packaging rollback")
                continue
            obj = s3.get_object(Bucket=BUCKET, Key=export_key(month))
            if obj["VersionId"] != version:
                raise RuntimeError("Consumer changed before backup")
            s3.put_object(Bucket=BUCKET, Key=prefix + month + "-before.parquet",
                          Body=obj["Body"].read(), ContentType="application/parquet")
        if not already_patched:
            b, k = table.metadata_location.removeprefix("s3://").split("/", 1)
            s3.copy_object(Bucket=BUCKET, Key=prefix + "lake-before.json",
                          CopySource={"Bucket": b, "Key": k})
        lam.update_function_code(
            FunctionName=FN, ImageUri=args.image,
            RevisionId=function["Configuration"]["RevisionId"],
        )
        print("Fallback image update submitted", flush=True)
        lam.get_waiter("function_updated_v2").wait(
            FunctionName=FN, WaiterConfig={"Delay": 5, "MaxAttempts": 36},
        )
        after_function = lam.get_function(FunctionName=FN)
        if after_function["Code"]["ResolvedImageUri"] != args.image:
            raise RuntimeError("Resolved image differs")
        if {k: after_function["Configuration"].get(k) for k in safe_config} != safe_config or (
            after_function["Configuration"]["Environment"]["Variables"] != env
        ):
            raise RuntimeError("Unexpected Lambda configuration change")
        latest = sfn.describe_state_machine(stateMachineArn=WORKFLOW)
        if json.loads(latest["definition"]) != before_definition:
            raise RuntimeError("Workflow changed during rollout; do not overwrite")
        if not already_patched:
            sfn.update_state_machine(stateMachineArn=WORKFLOW, definition=json.dumps(definition))
        after_workflow = sfn.describe_state_machine(stateMachineArn=WORKFLOW)
        if json.loads(after_workflow["definition"]) != definition:
            raise RuntimeError("Workflow readback differs")
        for key in ("roleArn", "loggingConfiguration", "tracingConfiguration", "encryptionConfiguration"):
            if after_workflow.get(key) != before_workflow.get(key):
                raise RuntimeError("Unexpected workflow configuration change")
        receipt = {"image": args.image, "lambda_active": after_function["Configuration"]["State"],
                   "workflow_revision": after_workflow["revisionId"],
                   "configuration_and_roles_unchanged": True, "validation": validation["result"]}
        save("deployment-verified.json", receipt)
        print(json.dumps(receipt), flush=True)
        return
    if not args.apply or not args.snapshot:
        raise ValueError("This phase requires --apply and the original --snapshot")
    idle()
    plan = load("plan.json")
    deployed = load("deployment-verified.json")
    if function["Code"]["ResolvedImageUri"] != deployed["image"]:
        raise RuntimeError("Deployed fallback image drifted")
    invoke = session.client("lambda", config=Config(read_timeout=920, retries={"max_attempts": 0}))
    if args.phase == "repair":
        if snapshot != plan["snapshot"]:
            raise RuntimeError("Lake changed before scoped recovery; do not replay blindly")
        for month, version in plan["consumer_versions"].items():
            if s3.head_object(Bucket=BUCKET, Key=export_key(month))["VersionId"] != version:
                raise RuntimeError("Consumer changed before scoped recovery")
        event = {"run_id": "repair-20261202-" + uuid4().hex, "trade_date": str(TARGET),
                 "fund_codes": plan["repair_codes"], "verify_money_funds": True,
                 "lookback_days": 14}
        save("repair-request.json", event)
        for turn in range(4):
            result = invoke.invoke(FunctionName=FN, InvocationType="RequestResponse",
                                   Payload=json.dumps(event).encode())
            payload = json.loads(result["Payload"].read())
            save(f"repair-round-{turn + 1}.json", payload)
            print(json.dumps(payload, ensure_ascii=False), flush=True)
            if result.get("FunctionError"):
                raise RuntimeError("Recovery Lambda failed; inspect its receipt")
            if not payload.get("continuation"):
                break
            event = payload["continuation"]
        if not payload.get("success") or not payload.get("complete"):
            raise RuntimeError("Recovery is incomplete; never publish partial acceptance")
        table.refresh()
        save("repair-verified.json", dict(payload, lake_snapshot=str(table.current_snapshot().snapshot_id)))
        return
    recovered = load("repair-verified.json")
    if snapshot != recovered["lake_snapshot"]:
        raise RuntimeError("Lake changed after recovery; inspect before export")
    state_raw = s3.get_object(Bucket=BUCKET, Key=recovered["checkpoint_key"])["Body"].read()
    if hashlib.sha256(state_raw).hexdigest() != recovered["checkpoint_sha256"]:
        raise RuntimeError("Repair checkpoint digest differs")
    state = json.loads(state_raw)
    audits = []
    for reference in state["audits"]:
        raw = s3.get_object(Bucket=BUCKET, Key=reference["checkpoint_key"])["Body"].read()
        if hashlib.sha256(raw).hexdigest() != reference["checkpoint_sha256"]:
            raise RuntimeError("Write-audit digest differs")
        audits.append(json.loads(raw))
    accepted = {}
    for month in ("2026-11", "2026-12"):
        old_raw = s3.get_object(Bucket=BUCKET, Key=prefix + month + "-before.parquet")["Body"].read()
        if month in recovered["changed_months"]:
            result = invoke.invoke(FunctionName=EXPORT, InvocationType="RequestResponse",
                                   Payload=json.dumps({"month": month}).encode())
            payload = json.loads(result["Payload"].read())
            if result.get("FunctionError") or not payload.get("success"):
                raise RuntimeError(f"Export failed for {month}: {payload}")
        obj = s3.get_object(Bucket=BUCKET, Key=export_key(month))
        if month not in recovered["changed_months"] and obj["VersionId"] != plan["consumer_versions"][month]:
            raise RuntimeError("Unchanged month was unexpectedly republished")
        stats = verify_preservation(frame(old_raw), frame(obj["Body"].read()), audits, month)
        accepted[month] = dict(stats, version=obj["VersionId"],
                               replication=obj.get("ReplicationStatus"),
                               republished=month in recovered["changed_months"])
        save(month + "-consumer-verified.json", accepted[month])
        print(json.dumps({month: accepted[month]}), flush=True)
    table.refresh()
    if str(table.current_snapshot().snapshot_id) != recovered["lake_snapshot"]:
        raise RuntimeError("Concurrent lake change during export acceptance")
    save("consumers-verified.json", accepted)


if __name__ == "__main__":
    main()
