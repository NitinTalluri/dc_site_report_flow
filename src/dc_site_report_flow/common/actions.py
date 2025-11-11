import pandas as pd

def prune_low_quality_address(df):

    # Initialize the new columns with default values
    df.loc[:, 'prune'] = False
    df.loc[:, 'prune_explanation'] = ''
    df.loc[:, 'address_quality'] = 1.0

    # Get the master addresses with their party_id and cluster label
    master_addresses = df[df['is_master_address']][['party_id', 'dbscan_cluster_label']]

    for index, row in df.iterrows():

        if row['is_master_address']:
            continue

        if row['ib_count_coverable'] <= 0:
            continue

        # Get the master address's party_id for the current cluster
        master_party_id = master_addresses.loc[
            master_addresses['dbscan_cluster_label'] == row['dbscan_cluster_label'], 'party_id'
        ].iloc[0]

        # Assess the row and get prune reason and address quality
        prune_reason, address_quality = assess_row(row, master_party_id)

        # Set prune flag and explanation if there's a reason. Party id must not match
        if prune_reason and (row['party_id'] != master_party_id):
            df.at[index, 'prune'] = True
            df.at[index, 'prune_explanation'] = prune_reason

        df.at[index, 'address_quality'] = address_quality

    return df


def assess_row(row, master_party_id):
    # helper function to determine the prune reason and calculate address quality

    reasons = []

    PRUNING_PENALTIES = {
        "geo_jitter_threshold_value": 30000,
        "penalty_high_geo_jitter_diff": 0.2,
        "penalty_cleansing_status": 0.2,
        "penalty_has_holds": 0.1,
        "penalty_addr_type": 0.2,
        "penalty_completeness_status": 0.2,
        "penalty_party_id_mismatch": 0.1,
    }

    # Define penalties for various conditions
    geo_jitter_threshold_value = PRUNING_PENALTIES['geo_jitter_threshold_value']
    penalty_high_geo_jitter_diff = PRUNING_PENALTIES['penalty_high_geo_jitter_diff']
    penalty_cleansing_status = PRUNING_PENALTIES['penalty_cleansing_status']
    penalty_has_holds = PRUNING_PENALTIES['penalty_has_holds']
    penalty_addr_type = PRUNING_PENALTIES['penalty_addr_type']
    penalty_completeness_status = PRUNING_PENALTIES['penalty_completeness_status']
    penalty_party_id_mismatch = PRUNING_PENALTIES['penalty_party_id_mismatch']

    quality = 1.0 if row['is_master_address'] else 1.0

    # Check for bad geo_jitter_diff_mean_meter
    if row['geo_jitter_diff_mean_sqr_meter'] >= geo_jitter_threshold_value:
        reasons.append("geo_jitter_diff_mean_sqr_meter: HIGH " + str(row['geo_jitter_diff_mean_sqr_meter']))
        quality -= penalty_high_geo_jitter_diff

    # Check for bad cleansing_status
    if row['cleansing_status'] in ['NOT_CLEANSED', None, 'None', 'SYSTEM_ERROR']:
        reasons.append('cleansing_status: ' + str(row['cleansing_status']))
        quality -= penalty_cleansing_status

    # Check for has_holds
    if row['has_holds'] == 'ON HOLD':
        reasons.append('has_holds: ' + str(row['has_holds']))
        quality -= penalty_has_holds

    # Check for bad addr_type
    if row['addr_type'] in [None, 'None', 'Locality', 'Postal', 'PostalLoc']:
        reasons.append('addr_type: ' + str(row['addr_type']))
        quality -= penalty_addr_type

    # Check for bad completeness_status
    if row['completeness_status'] in ['INCOMPLETE', None, 'None']:
        reasons.append('completeness_status: ' + str(row['completeness_status']))
        quality -= penalty_completeness_status

    # Check for party_id match
    if (len(reasons) > 0) and (not row['is_master_address'] and row['party_id'] != master_party_id):
        reasons.append(f'party_id_mismatch: {row["party_id"]} did not match master_party_id: {master_party_id}')
        quality -= penalty_party_id_mismatch

    # Ensure quality is within the range [0, 1]
    quality = max(min(quality, 1.0), 0.0)

    return ', '.join(reasons), quality


def format_workbook(
    writer: "ExcelWriter", df_single: pd.DataFrame
):
    def try_autofit(sheet: "Worksheet"):
        if hasattr(sheet, "autofit"):
            sheet.autofit()

    sheet_single = writer.sheets["Site Report"]
    sheet_single.add_table(
        0,
        0,
        last_row=max(len(df_single), 1),
        last_col=len(df_single.columns) - 1,
        options={
            "header_row": True,
            "name": "Site Report",
            "autofilter": False,
            "columns": [{"header": col} for col in df_single.columns.tolist()],
        },
    )

    for sheet in writer.sheets.values():
        try_autofit(sheet)
