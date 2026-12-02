"""Pure, narrowly scoped state-machine transformation; no AWS side effects."""
from copy import deepcopy


NEW_STATES = {
    "FundFallbackSeed", "FundFallbackContinueChoice", "FundFallbackWait",
    "FundFallbackResumeInput", "FundFallbackComplete",
}


def fund_states(definition):
    matches = []
    def walk(value):
        if isinstance(value, dict):
            states = value.get("States", {})
            if "InvokeFundFallback" in states:
                matches.append(states)
            for nested in value.values():
                walk(nested)
        elif isinstance(value, list):
            for nested in value:
                walk(nested)
    walk(definition)
    if len(matches) != 1:
        raise ValueError("Expected exactly one original fallback branch")
    return matches[0]


def patch_workflow(definition, expected_lambda):
    result = deepcopy(definition)
    states = fund_states(result)
    task = states["InvokeFundFallback"]
    if task.get("Resource") != expected_lambda:
        raise ValueError("Unexpected fallback Lambda resource")
    if NEW_STATES & states.keys():
        raise ValueError("Continuation states already exist; inspect before replacing")
    if task.get("Parameters") != {} or task.get("End") is not True:
        raise ValueError("Original fallback task has drifted")
    if states["FundPartitionMap"].get("Next") != "InvokeFundFallback":
        raise ValueError("Original partition fanout has drifted")
    task.pop("Parameters")
    task.pop("End")
    task["Next"] = "FundFallbackContinueChoice"
    states["FundPartitionMap"]["Next"] = "FundFallbackSeed"
    states.update({
        "FundFallbackSeed": {
            "Type": "Pass", "Parameters": {"run_id.$": "$$.Execution.Id"},
            "Next": "InvokeFundFallback",
        },
        "FundFallbackContinueChoice": {
            "Type": "Choice", "Choices": [{
                "Variable": "$.continuation", "IsPresent": True,
                "Next": "FundFallbackWait",
            }], "Default": "FundFallbackComplete",
        },
        "FundFallbackWait": {
            "Type": "Wait", "Seconds": 10, "Next": "FundFallbackResumeInput",
        },
        "FundFallbackResumeInput": {
            "Type": "Pass", "InputPath": "$.continuation", "Next": "InvokeFundFallback",
        },
        "FundFallbackComplete": {"Type": "Pass", "End": True},
    })
    return result
