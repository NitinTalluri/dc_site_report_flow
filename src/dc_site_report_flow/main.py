from io import BytesIO
import pandas as pd
import json
import numpy as np
import traceback
from datetime import datetime
from common_prefect_next.blocks.aws import get_aws_credentials
from common_prefect_next.blocks.data_canvas import get_notification_block
from common_prefect_next.blocks.database import TWarehouse, Warehouse
from common_prefect_next.blocks.environment import Env, TEnv
from common_prefect_next.handlers.failure import handle_failure
from common_prefect_next.logging.models.messages import MessageStatus
from common_prefect_next.utils import log_versions, setup_extra_loggers
from prefect import flow, get_run_logger
from sqlalchemy import Engine

from dc_site_report_flow.common.models import Payload
from dc_site_report_flow.common.queries import (
    load_eng_gu_acat_id_mapping_stmt,
    make_select_statement,
    load_acat_site_ids_stmt,
    fetch_metrics_stmt
)
from dc_site_report_flow.common.settings import Settings, all_columns
from dc_site_report_flow.common.actions import prune_low_quality_address, format_workbook


@flow(on_failure=[handle_failure], on_crashed=[handle_failure])
@setup_extra_loggers
@log_versions({"common_prefect_next"})
def create_site_report(
    payload: Payload,
    env: TEnv | Env,
    warehouse: TWarehouse | Warehouse = Warehouse.large,
) -> str | None:
    """
    Generate an Excel Report of a SQL query result and upload it to S3.
    """
    logger = get_run_logger()
    logger.info("Starting create SITE Report flow")

    settings = Settings(env=env, warehouse=warehouse, request_id=payload.request_id)

    # snowflake connection object
    snowflake_engine = settings.get_engine()

    # S3 session and client
    aws_credentials = get_aws_credentials()
    s3_client = aws_credentials.get_s3_client()

    # set notification block
    notify_block = get_notification_block(env=env)
    notify_block.notification_id = payload.notification_id

    site_report_df, GU_IDs, ACAT_CUST_IDs = process_one_eng(
        dc_engagement_id=payload.dc_engagement_id,
        engine=snowflake_engine
    )
    site_report_df = site_report_df.rename(columns={"site_use_id": "site_id"})

    stats_df, metrics_df = generate_metrics(
        dc_engagement_id=payload.dc_engagement_id,
        GU_IDs=GU_IDs,
        ACAT_CUST_IDs=ACAT_CUST_IDs,
        site_report_df=site_report_df,
        engine=snowflake_engine
    )
    df_bytes, json_data = package_workbook(
        site_report_df=site_report_df,
        stats_df=stats_df,
        metrics_df=metrics_df,
    )

    s3_uri = settings.get_s3_uri()
    logger.info(f"Uploading report {s3_uri.file_name} to S3: {s3_uri.bucket}/{s3_uri.key}")

    s3_client.put_object(
        Bucket=s3_uri.bucket,
        Key=s3_uri.key,
        Body=df_bytes,
    )
    logger.info(f"Report {s3_uri.file_name} uploaded to S3: {s3_uri.bucket}/{s3_uri.key}")
    file_path = f"s3://{s3_uri.bucket}/{s3_uri.key}"
    notify_block.send_download_link(
        url=file_path, status=MessageStatus.result, label="Download Report"
    )

    json_key = s3_uri.key.replace("/excel/", "/json/").replace(".xlsx", ".json")
    json_filename = s3_uri.file_name.replace(".xlsx", ".json")
    s3_client.put_object(
        Bucket=s3_uri.bucket,
        Key=json_key,
        Body=(bytes(json.dumps(json_data).encode('UTF-8')))
    )
    logger.info(f"Report {json_filename} uploaded to S3: {s3_uri.bucket}/{json_key}")


def process_one_eng(
        dc_engagement_id: int,
        engine: "Engine"
) -> tuple:

    logger = get_run_logger()
    try:
        start_time = datetime.now()
        mapping_query = load_eng_gu_acat_id_mapping_stmt(dc_engagement_id=str(dc_engagement_id))

        with engine.begin() as conn:
            try:
                mapping_df = pd.read_sql(mapping_query, conn)
            except Exception as e:
                logger.exception(f"Query Execution failed, {e}")
                raise

        logger.info(mapping_df.head())

        GU_IDs = mapping_df['global_ultimate_ids'].loc[0]
        GU_ID_LIST = [int(i) for i in GU_IDs.split(",")]
        ACAT_CUST_IDs = mapping_df['acat_customer_ids'].loc[0]
        logger.info(f"GU IDs to process: {GU_IDs}, GU ID LIST: {GU_ID_LIST}, ACAT Customer IDs: {ACAT_CUST_IDs}")

        if len(GU_ID_LIST) == 0:
            logger.info(f"No GU IDs found for the engagement id {dc_engagement_id}. Skipping to another engagement.")
            return

        if (ACAT_CUST_IDs == '') or (ACAT_CUST_IDs == np.nan) or (ACAT_CUST_IDs == None):
            logger.info(f"No ACAT CUSTOMER IDs found for the engagement id {dc_engagement_id}. Running REGULAR (NON_ACAT) ranking...")
            df_final = regular_ranking(GU_IDs, engine)

        else:
            logger.info(f"ACAT CUSTOMER IDs found for the engagement id {dc_engagement_id}. Running ACAT ranking...")
            df_final = acat_ranking(ACAT_CUST_IDs, GU_IDs, engine)

            # Re-rank, update Master Sites, and Re-prune Secondary Sites
            for GU_ID in GU_ID_LIST:
                logger.info(f"processing {GU_ID}. DF {df_final.shape}")
                df_final = update_master_address(df_final, GU_ID)

            # Create the site_classification column based on is_master_address
            df_final['site_classification'] = df_final['is_master_address'].apply(
                lambda x: 'primary site' if x is True else ('secondary site' if x is False else 'stand alone site')
            )
            df_final.loc[df_final['acat_scope'] == 'invalid_acat', 'master_address_site_id'] = np.nan

        df_final = df_final.rename(columns={"master_address_site_id": "master_site_id",
                                            "site_classification": "customer_site_classification"})

        for column in all_columns:
            if column not in df_final.columns:
                df_final[column] = None

        df_final = df_final[all_columns]
        df_final = df_final.reset_index(drop=True)

        end_time = datetime.now()
        logger.info('Process One Engagement Duration: {}'.format(end_time - start_time))

        return df_final, GU_IDs, ACAT_CUST_IDs

    except Exception as e:
        error_traceback = traceback.format_exc()
        print(f"An error occurred: {e}\nFull traceback:\n{error_traceback}")
        with open('error_log.txt', 'a') as f:
            f.write(f"Error processing ENG_ID {dc_engagement_id}: {e}\nFull traceback:\n{error_traceback}\n")
        return None


def regular_ranking(
        GU_IDs: int,
        engine: "Engine"
) -> pd.DataFrame:
    """Load cluster and existing ranking data"""

    logger = get_run_logger()

    stmt = make_select_statement(GU_IDs)
    with engine.begin() as conn:
        try:
            cluster_data_df = pd.read_sql(stmt, conn)
            logger.info("NOTE: Using install_site_id as site_use_id.")
            cluster_data_df = cluster_data_df.drop(['site_use_id'], axis=1)
            cluster_data_df = cluster_data_df.rename(columns={"install_site_id": "site_use_id"})

        except Exception as e:
            cluster_data_df = pd.DataFrame()
            logger.exception("Query Execution failed", e)

    if len(cluster_data_df) == 0:
        logger.info(f"No master site cluster data found for the GU(s) {GU_IDs}!. Skipping to another GU ID...")
        df = pd.DataFrame()
        return df

    # add two extra columns master_address_site_id and acat_scope for later
    cluster_data_df.loc[:, 'master_address_site_id'] = np.nan
    cluster_data_df['acat'] = "Not Applicable"
    cluster_data_df['acat_scope'] = 'no_acat_definition_provided'

    # Identify the master address for each cluster
    master_addresses = cluster_data_df[cluster_data_df['is_master_address'] == True][
        ['gu_id', 'site_use_org_id', 'dbscan_cluster_label', 'site_use_id']]
    master_addresses = master_addresses.rename(columns={'site_use_id': 'master_address_site_id'})

    # Merge the master addresses back to the original DataFrame
    cluster_data_df = cluster_data_df.merge(master_addresses, on=['gu_id', 'site_use_org_id', 'dbscan_cluster_label'], how='left')

    # Update the master_address_site_id column
    cluster_data_df['master_address_site_id'] = cluster_data_df['master_address_site_id_y'].combine_first(cluster_data_df['site_use_id'])
    cluster_data_df = cluster_data_df.drop(columns=['master_address_site_id_y'])
    cluster_data_df['master_address_site_id'] = cluster_data_df['master_address_site_id'].astype(int)
    cluster_data_df = cluster_data_df.drop(['master_address_site_id_x'], axis=1)

    # Create the site_classification column based on is_master_address
    cluster_data_df['site_classification'] = cluster_data_df['is_master_address'].apply(
        lambda x: 'primary site' if x is True else ('secondary site' if x is False else 'stand alone site')
    )
    cluster_data_df = cluster_data_df.sort_values(by=['gu_id', 'site_use_org_id', 'dbscan_cluster_label', 'weighted_score'], ascending=False)

    return cluster_data_df


def acat_ranking(
        ACAT_CUST_IDs: int,
        GU_IDs: int,
        engine: "Engine"
) -> pd.DataFrame:

    logger = get_run_logger()

    acat_site_ids_stmt = load_acat_site_ids_stmt(ACAT_CUST_IDs, GU_IDs)
    stmt = make_select_statement(GU_IDs)

    with engine.begin() as conn:
        try:
            acat_site_ids_df = pd.read_sql(acat_site_ids_stmt, conn)
            cluster_data_df = pd.read_sql(stmt, conn)
            logger.info("Using install_site_id as site_use_id.")
            cluster_data_df = cluster_data_df.drop(['site_use_id'], axis=1)
            cluster_data_df = cluster_data_df.rename(columns={"install_site_id": "site_use_id"})

        except Exception as e:
            cluster_data_df = pd.DataFrame()
            acat_site_ids_df = pd.DataFrame()
            logger.exception("Query Execution failed", e)

    if len(acat_site_ids_df) == 0:
        logger.info(f"No ACAT site IDs found for the ACAT_CUST_ID(s) {ACAT_CUST_IDs}!. All the records will be tagged as acat_scope=invalid_acat!")

    if len(cluster_data_df) == 0:
        logger.info(f"No master site cluster data found for the GU(s) {GU_IDs}! Skipping to another GU ID...")
        df = pd.DataFrame()
        return df

    # Merge cluster df (left) and ACAT site df (right) - left merge
    merge_df = pd.merge(cluster_data_df, acat_site_ids_df, on='site_use_id', how='left', indicator=True)
    merge_df['acat'] = merge_df['_merge'].apply(lambda x: 'Included' if x == 'both' else 'Not Included')
    merge_df = merge_df.drop(columns=['_merge'])
    merge_df.loc[:, 'master_address_site_id'] = np.nan
    merge_df['acat_scope'] = np.nan
    merge_df['acat_scope'] = merge_df['acat'].replace({"Not Included": "invalid_acat", "Included": "valid_acat"})

    # De-preference sites that are NOT included in ACAT
    merge_df.loc[merge_df['acat'] == 'Not Included', 'weighted_score'] -= 99999999999

    return merge_df


def update_master_address(
        df: pd.DataFrame,
        GU_ID: int
) -> pd.DataFrame:

    logger = get_run_logger()

    SITE_USE_ORG_IDS = list(df[df['gu_id'] == GU_ID]['site_use_org_id'].unique())
    logger.info(f"SITE_USE_ORG_IDS: {SITE_USE_ORG_IDS}")

    if len(SITE_USE_ORG_IDS) == 0:
        logger.info(f"No SITE_USE_ORG_IDs found for GU_ID: {GU_ID}. Continuing to next GU_ID.")
        return df

    for SITE_USE_ORG_ID in SITE_USE_ORG_IDS:
        logger.info(f"PROCESSING GU_ID : {GU_ID} AND OU_ID: {SITE_USE_ORG_ID}")

        # Get unique cluster labels for the current GU_ID and SITE_USE_ORG_ID
        cluster_labels = df[(df['gu_id'] == GU_ID) & (df['site_use_org_id'] == SITE_USE_ORG_ID)][
            'dbscan_cluster_label'].dropna().unique()

        for cluster_label in cluster_labels:
            df_temp_with_scores = df[(df['gu_id'] == GU_ID) &
                                     (df['site_use_org_id'] == SITE_USE_ORG_ID) &
                                     (df['dbscan_cluster_label'] == cluster_label)]

            # If scores were calculated, select the master address - for weighted_score and master site
            if not df_temp_with_scores.empty:
                # Sort by weighted_score in descending order
                df_temp_with_scores = df_temp_with_scores.sort_values(by='weighted_score', ascending=False)

                # Find the row with the highest score where acat is 'Included' and weighted_score is positive
                master_address_row = df_temp_with_scores[(df_temp_with_scores['acat'] == 'Included')]

                if not master_address_row.empty:
                    master_address_row = master_address_row.iloc[0]
                    master_address = master_address_row['place_addr']
                    master_coordinates = [master_address_row['latitude'], master_address_row['longitude']]
                    master_address_site_id = master_address_row['site_use_id']

                    # Get the indices of the rows in the cluster
                    cluster_indices = df_temp_with_scores.index

                    # Update the master address information for all rows in the cluster
                    df.loc[cluster_indices, 'is_master_address'] = df.loc[
                                                                       cluster_indices].index == master_address_row.name
                    df.loc[cluster_indices, 'master_address'] = master_address
                    df.loc[cluster_indices, 'master_coordinates'] = str(master_coordinates)
                    df.loc[cluster_indices, 'master_address_site_id'] = master_address_site_id

                else:
                    cluster_indices = df_temp_with_scores.index
                    df.loc[cluster_indices, 'master_address_site_id'] = np.nan

            # Filter the DF for the current cluster label for pruning
            df_temp_w_master_addr = df[(df['gu_id'] == GU_ID) &
                                       (df['site_use_org_id'] == SITE_USE_ORG_ID) &
                                       (df['dbscan_cluster_label'] == cluster_label)]

            if (not df_temp_w_master_addr.empty) and (not master_address_row.empty):
                df_temp_w_master_addr = prune_low_quality_address(df_temp_w_master_addr)

                # Update the prune information for all rows in the cluster
                df.loc[df_temp_w_master_addr.index, 'prune'] = df_temp_w_master_addr['prune']
                df.loc[df_temp_w_master_addr.index, 'prune_explanation'] = df_temp_w_master_addr['prune_explanation']
                df.loc[df_temp_w_master_addr.index, 'address_quality'] = df_temp_w_master_addr['address_quality']

    df['master_address_site_id'] = df['master_address_site_id'].astype('Int64')
    df = df.sort_values(by=['gu_id', 'site_use_org_id', 'dbscan_cluster_label', 'weighted_score'], ascending=False)

    return df


def generate_metrics(
        dc_engagement_id: int,
        GU_IDs: int,
        ACAT_CUST_IDs: int,
        site_report_df: pd.DataFrame,
        engine: "Engine"
) -> tuple:

    logger = get_run_logger()

    stmt = fetch_metrics_stmt(GU_IDs)
    with engine.begin() as conn:
        try:
            metrics_df = pd.read_sql(stmt, conn)
            metrics_df.loc[:, 'timestamp'] = pd.to_datetime(metrics_df['timestamp'])
            metrics_df = metrics_df.sort_values(by=['gu_id', 'site_use_org_id', 'timestamp'],
                                                ascending=[True, True, False])
            metrics_df = metrics_df.drop_duplicates(subset=['gu_id', 'site_use_org_id'], keep='first')
        except Exception as e:
            metrics_df = pd.DataFrame()
            logger.exception("Query Execution failed", e)

    site_use_org_ids = list(site_report_df['site_use_org_id'].unique())
    num_total_sites = site_report_df.shape[0]
    logger.info(f"Number of total sites/records: {num_total_sites}")

    num_sites_with_cluster_label = site_report_df.dropna(subset=['dbscan_cluster_label']).shape[0]
    logger.info(f"Number of sites with a cluster label:{num_sites_with_cluster_label}")

    # Initialize default values
    num_sites_with_cluster_label_prcnt = 0
    cluster_compression_prcnt = 0
    site_compression_prcnt = 0

    if num_total_sites > 0:
        num_sites_with_cluster_label_prcnt = round((num_sites_with_cluster_label / num_total_sites) * 100, 2)
        print(f"Percentage of sites with a cluster label: {num_sites_with_cluster_label_prcnt}%")

    num_of_pruned_sites = site_report_df[site_report_df['prune'] == True].shape[0]
    logger.info(f"Number of pruned sites: {num_of_pruned_sites}")

    number_of_primary_sites = site_report_df[site_report_df['customer_site_classification'] == "primary site"].shape[0]
    print("Number of primary sites:", number_of_primary_sites)

    cluster_compression = f"From {num_sites_with_cluster_label} To {number_of_primary_sites} sites"
    print(f"Cluster compression: From {num_sites_with_cluster_label} To {number_of_primary_sites} sites")

    if num_sites_with_cluster_label > 0:
        cluster_compression_prcnt = round(100 - (number_of_primary_sites / num_sites_with_cluster_label) * 100, 2)
        print(f"Cluster compression rate: {cluster_compression_prcnt} %")

    if num_total_sites > 0:
        site_compression_prcnt = round((1 - ((num_total_sites + (
                    number_of_primary_sites - num_sites_with_cluster_label)) / num_total_sites)) * 100, 2)
        print(f"Site compression rate: {site_compression_prcnt} %")

    stats = {
        "dc_engagement_id": dc_engagement_id,
        "global_ultimate_ids": GU_IDs,
        "acat_customer_ids": ACAT_CUST_IDs,
        "number_site_use_org_ids": len(site_use_org_ids),
        "num_total_sites": num_total_sites,
        "num_sites_with_cluster_label": num_sites_with_cluster_label,
        "num_sites_with_cluster_label_prcnt": num_sites_with_cluster_label_prcnt,
        "num_of_pruned_sites": num_of_pruned_sites,
        "number_of_primary_sites": number_of_primary_sites,
        "cluster_compression": cluster_compression,
        "cluster_compression_prcnt": cluster_compression_prcnt,
        "site_compression_prcnt": site_compression_prcnt
    }

    stats_df = pd.DataFrame([stats])
    stats_df.columns = [col.upper() for col in stats_df.columns]
    metrics_df.columns = [col.upper() for col in metrics_df.columns]

    stats_df = stats_df.reset_index(drop=True)
    metrics_df = metrics_df.reset_index(drop=True)

    return stats_df, metrics_df


def package_workbook(
        site_report_df: pd.DataFrame,
        stats_df: pd.DataFrame,
        metrics_df: pd.DataFrame,
) -> tuple[bytes, str]:
    """Generate workbook for site report"""

    logger = get_run_logger()
    logger.info(f"site_report_df: {len(site_report_df)}".ljust(8))

    fp = BytesIO()
    writer = pd.ExcelWriter(fp, engine="xlsxwriter")
    site_report_df.to_excel(writer, sheet_name="Site Report", index=False)
    stats_df.to_excel(writer, sheet_name='stats_eng', index=False)
    metrics_df.to_excel(writer, sheet_name='stats_gu_ou', index=False)

    format_workbook(writer, site_report_df)

    writer.close()
    fp.seek(0)

    site_report_df['site_id'] = site_report_df['site_id'].astype(np.int64)
    site_report_df.set_index('site_id', inplace=True)

    output_json = f"""   
    {dict(single=site_report_df['cr_party_id'].to_dict())} 
    """

    return fp.getvalue(), output_json
