from pathlib import Path
from typing import Callable

import pytest
import yaml


@pytest.fixture
def deployment_yaml() -> Callable[[str], dict]:
    def _deployment_yaml(env):
        if env == "prod":
            fp = Path(__file__).parent.parent / "prefect.yaml"
        elif env == "dev":
            fp = Path(__file__).parent.parent / "prefect.dev.yaml"
        else:
            msg = f"Invalid environment: {env}"
            raise ValueError(msg)
        data = yaml.safe_load(fp.read_text())
        return data

    return _deployment_yaml


def check_k_v(k, v):
    if isinstance(v, dict):
        assert v.get("__prefect_kind") == "jinja", (
            f"Jinja template not correctly defined for {k}: {v}"
        )
        assert v.get("template"), f"Jinja template not correctly defined for {k}: {v}"
        assert v.get("template").startswith("{{"), (
            f"Jinja template not correctly defined for {k}: {v}"
        )
    else:
        assert isinstance(v, (str, int)), (
            f"Parameter {k} is not a string or number: {v}"
        )


def check_bad_keys(params):
    bad_keys = {"template", "__prefect_kind"}

    bad_keys_in_params = set(params.keys()) & bad_keys
    assert not bad_keys_in_params, (
        f"Bad keys in trigger parameters: {bad_keys_in_params}"
    )


def check_tagged_env(deployment, env):
    assert env in deployment.get("tags", []), (
        f"Environment {env} not tagged in deployment {deployment['name']}"
    )


def check_env_parameters(deployment, env):
    # Check that the parameters have an 'env' == env
    assert deployment.get("parameters", {}).get("env") == env, (
        f"Missing or incorrect 'env' parameter for {deployment['name']} in {env=}"
    )


def check_flow_named_env(deployment, env):
    # Check that the flow name is named with a suffix _env
    assert deployment["name"].endswith(f"_{env}"), f"Flow name does not end with {env=}"


def check_work_queue_matches_env(deployment, env):
    work_pool = deployment["work_pool"]
    work_queue = work_pool["work_queue_name"]
    assert env.lower() in work_queue, f"Work queue {work_queue} does not include {env=}"


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_deployment_parameters(deployment_yaml: Callable[[str], dict], env: str):
    """
    Test that our YAML anchors are correctly defined

    - Parameters for triggers should be key: value where value is a string, or number
    - OR {"template": "string", "__prefect_kind": "jinja"}

    Parameters with a key of 'template' or '__prefect_kind' are likely bad yaml anchors

    """
    data = deployment_yaml(env)
    deployments = data["deployments"]

    for deployment in deployments:
        print(f"Deployment: {deployment['name']}")
        check_flow_named_env(deployment, env)
        check_env_parameters(deployment, env)
        check_tagged_env(deployment, env)
        check_work_queue_matches_env(deployment, env)
        for trigger in deployment.get("triggers", []):
            trigger_params = trigger.get("parameters", {})
            print(trigger_params)
            for k, v in trigger_params.items():
                check_k_v(k, v)
            check_bad_keys(trigger_params)
        