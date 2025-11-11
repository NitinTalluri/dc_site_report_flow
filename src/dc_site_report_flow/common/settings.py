import os
from typing import TYPE_CHECKING, Optional

from common_prefect_next.blocks.database import TWarehouse, Warehouse
from common_prefect_next.blocks.environment import Env, TEnv
from common_prefect_next.utils import S3UriComponents

if TYPE_CHECKING:
    from sqlalchemy import Engine


class Settings:
    env: TEnv
    warehouse: TWarehouse
    request_id: int
    debug: bool
    output_bucket: str
    workflow_name: str

    def __init__(
        self, env: TEnv | Env, warehouse: TWarehouse | Warehouse, request_id: int
    ) -> None:
        self.env = Env(env).value
        self.warehouse = Warehouse(warehouse).value
        self.request_id = request_id
        self.db_url = self.get_db_url_()
        self.db_schema = self.get_db_schema_()
        self.debug = os.getenv("DEBUG", "false").lower() == "true"
        self.output_bucket = os.getenv("OUTPUT_BUCKET", "dc-serial-resolution")
        self.workflow_name = os.getenv("WORKFLOW_NAME", "dc-site-report")

    def get_db_schema_(self) -> str:
        from common_prefect_next.tasks.db import get_db_schema

        return get_db_schema(self.env, schema=None)

    def get_db_url_(self) -> str:
        from common_prefect_next.tasks.db import get_db_url

        return get_db_url(env=self.env, warehouse=self.warehouse)

    def get_engine(
        self, db_url: Optional[str] = None, **session_kwargs: dict
    ) -> "Engine":
        from common_prefect_next.tasks.db import get_engine

        return get_engine(
            db_url if db_url is not None else self.db_url, **session_kwargs
        )

    def get_s3_uri(self) -> S3UriComponents:
        return S3UriComponents(
            bucket=self.output_bucket,
            key=f"{self.workflow_name}/{self.env}/excel/{self.request_id}.xlsx",
            file_name=f"{self.request_id}.xlsx",
        )


all_columns = [
        'gu_id', 'site_use_org_id', 'dbscan_cluster_label', 'customer_name', 'gu_name',
        'site_business_entity', 'place_addr', 'site_use_id', 'master_site_id',
        'customer_site_classification', 'acat_scope', 'weighted_score', 'is_master_address',
        'master_address', 'master_coordinates', 'dbscan_number_of_addresses_in_cluster',
        'prune', 'prune_explanation', 'address_quality', 'ib_count_covered',
        'ib_count_uncovered', 'ib_count_never_covered', 'ib_count_total', 'ib_count_coverable',
        'address1', 'address2', 'address3', 'address4', 'parsed_street_number', 'city', 'state',
        'country', 'orig_country', 'postal_code', 'parsed_extra6', 'parsed_street_name',
        'parsed_country_desc', 'short_label', 'cleansing_message', 'cleansing_status',
        'completeness_status', 'has_holds', 'addr_type', 'longitude', 'latitude',
        'cr_party_id', 'party_id', 'customer_id', 'address_id',
        'dbscan_average_haversine_distance_within_cluster_meter', 'acat'
]
