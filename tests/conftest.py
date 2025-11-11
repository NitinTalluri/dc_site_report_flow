import pytest
from common_prefect_next.blocks.database import Warehouse
from dc_site_report_flow.common.settings import Settings


@pytest.fixture
def db_engine():
    settings = Settings(env="dev", warehouse=Warehouse.x_small, request_id=211705)
    engine = settings.get_engine()
    yield engine
