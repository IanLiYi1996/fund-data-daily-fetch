from copy import deepcopy
import importlib.util
from pathlib import Path

import pytest


path = Path(__file__).parents[1] / "scripts/fallback_workflow.py"
spec = importlib.util.spec_from_file_location("fallback_workflow", path)
workflow = importlib.util.module_from_spec(spec)
spec.loader.exec_module(workflow)

ARN = "arn:aws:lambda:us-east-1:123456789012:function:fallback"


def original():
    return {"StartAt": "Collect", "States": {"Collect": {
        "Type": "Parallel", "End": True, "Branches": [
            {"StartAt": "FundPartitionMap", "States": {
                "FundPartitionMap": {"Type": "Map", "Next": "InvokeFundFallback"},
                "InvokeFundFallback": {
                    "Type": "Task", "Resource": ARN, "Parameters": {}, "End": True,
                    "Retry": [{"ErrorEquals": ["ServiceFailure"]}],
                },
            }},
            {"StartAt": "Stock", "States": {"Stock": {
                "Type": "Task", "Resource": "unchanged-stock", "End": True,
            }}},
        ],
    }}}


def test_other_branches_and_task_permissions_unchanged():
    before = original()
    after = workflow.patch_workflow(before, ARN)
    assert before == original()
    assert before["States"]["Collect"]["Branches"][1] == after["States"]["Collect"]["Branches"][1]
    task = workflow.fund_states(after)["InvokeFundFallback"]
    assert task["Resource"] == ARN
    assert task["Retry"] == workflow.fund_states(before)["InvokeFundFallback"]["Retry"]
    assert "Parameters" not in task  # pass the seed/resume event, not {} again
    assert task["Next"] == "FundFallbackContinueChoice"
    assert workflow.fund_states(after)["FundFallbackResumeInput"]["Next"] == "InvokeFundFallback"


def test_drift_and_double_patch_rejected():
    before = original()
    with pytest.raises(ValueError, match="resource"):
        workflow.patch_workflow(before, "another-arn")
    after = workflow.patch_workflow(before, ARN)
    with pytest.raises(ValueError, match="already"):
        workflow.patch_workflow(after, ARN)
    changed = deepcopy(before)
    workflow.fund_states(changed)["InvokeFundFallback"]["Parameters"] = {"unexpected": True}
    with pytest.raises(ValueError, match="drifted"):
        workflow.patch_workflow(changed, ARN)
