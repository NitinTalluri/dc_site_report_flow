import pytest
from dc_site_report_flow.common.settings import Settings
from common_prefect_next.blocks.environment import Env
from common_prefect_next.blocks.database import Warehouse


@pytest.mark.parametrize("env", ["dev", "prod"])
def test_settings_get_engine(env):
    settings = Settings(env=Env(env), warehouse=Warehouse.x_small, request_id=211705)
    try:
        engine = settings.get_engine()
        assert engine is not None
    except Exception as e:
        pytest.fail(f"get_engine raised an exception: {e}")

    if env == "dev":
        assert "CPS_DSCI_BR".lower() in settings.db_url.lower(), "DB URL does not contain expected string for dev environment"
    elif env == "prod":
        assert "CPS_DSCI_API".lower() in settings.db_url.lower(), "DB URL does not contain expected string for prod environment"
    else:
        raise ValueError(f"Invalid env: {env}")
