from sqlalchemy import text


def load_eng_gu_acat_id_mapping_stmt(dc_engagement_id: str):

    stmt = text("""
        WITH active AS (
            SELECT DISTINCT p.CR_PARTY_ID, p.DC_ENGAGEMENT_ID
            FROM DC_ENGAGEMENT_HDR e
            LEFT JOIN DC_PARTY_LINKS p ON (p.DC_ENGAGEMENT_ID = e.DC_ENGAGEMENT_ID AND p.IS_DELETED = 'F')
            WHERE e.IS_DELETED = 'F' AND e.DC_ENGAGEMENT_ID = :dc_engagement_id
        ),
        actual_gus AS (
            SELECT DISTINCT active.DC_ENGAGEMENT_ID, h.GLOBAL_ULTIMATE_ID
            FROM active
            JOIN EDW_MASTER_ETL_DB.SS.CRT_XXNGCR_DNM_RELATIONSHIPS h ON (h.PARTY_ID = active.CR_PARTY_ID)
        ),
        actual_gus_with_ACAT AS (
            SELECT DISTINCT p.ACAT_CUSTOMER_ID, p.DC_ENGAGEMENT_ID
            FROM DC_ENGAGEMENT_HDR e
            LEFT JOIN DC_ACAT_LINKS p ON (p.DC_ENGAGEMENT_ID = e.DC_ENGAGEMENT_ID AND p.IS_DELETED = 'F')
            WHERE e.IS_DELETED = 'F' AND e.DC_ENGAGEMENT_ID = :dc_engagement_id
        )
        SELECT actual_gus.DC_ENGAGEMENT_ID, 
               LISTAGG(DISTINCT actual_gus.GLOBAL_ULTIMATE_ID, ',') AS GLOBAL_ULTIMATE_IDs, 
               LISTAGG(DISTINCT actual_gus_with_ACAT.ACAT_CUSTOMER_ID, ',') AS ACAT_CUSTOMER_IDs
        FROM actual_gus 
        LEFT JOIN actual_gus_with_ACAT ON (actual_gus.DC_ENGAGEMENT_ID = actual_gus_with_ACAT.DC_ENGAGEMENT_ID)
        GROUP BY actual_gus.DC_ENGAGEMENT_ID
        """).bindparams(dc_engagement_id=dc_engagement_id)

    return stmt


def make_select_statement(GU_IDs):
    stmt = text("""
        SELECT * FROM CPS_DB.CPS_DSCI_API.DC_MASTER_SITE WHERE GU_ID IN (:GU_IDs)
        """).bindparams(GU_IDs=GU_IDs)

    return stmt


def load_acat_site_ids_stmt(ACAT_CUST_IDs, GU_IDs):
    stmt = f"""
        WITH rules AS (
            SELECT SITE_USE_ID, CAV_BU_ID,
                   CASE
                       WHEN EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                    WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                      AND INCEXCFLAG = 'INC'
                                      AND DATALEVEL = 'GU'
                                      AND I.GU_ID = GU.GU_ID) THEN 'Y'
                       ELSE 'N' END GU_INCLUDED,
                   CASE
                       WHEN EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                    WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                      AND INCEXCFLAG = 'INC'
                                      AND BU_STATUS = 'FULL'
                                      AND CUSTOMER_TYPE = 'CXEA'
                                      AND GU.CAV_BU_ID = I.BU_ID) THEN 'Y'
                       ELSE 'N' END CAV_BU_INCLUDED,
                   CASE
                       WHEN EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                    WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                      AND INCEXCFLAG = 'INC'
                                      AND DATALEVEL = 'PARTY'
                                      AND I.PARTY_ID = GU.CR_PARTY_ID) THEN 'Y'
                       WHEN EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                    WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                      AND INCEXCFLAG = 'INC'
                                      AND BU_STATUS = 'PARTIAL'
                                      AND CUSTOMER_TYPE = 'CXEA'
                                      AND COALESCE(I.PARTY_ID, I.CR_PARTY_ID, I.HQ_CR_PARTY_ID) = GU.CR_PARTY_ID) THEN 'Y'
                       ELSE 'N' END CR_PARTY_INCLUDED,
                   CASE
                       WHEN EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                    WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                      AND INCEXCFLAG = 'INC'
                                      AND DATALEVEL = 'SITE'
                                      AND SITE_USE_CODE = 'INSTALL_AT'
                                      AND I.PARTY_ID = GU.CR_PARTY_ID) THEN 'Y'
                       ELSE 'N' END SITE_INCLUDED,
                   CASE
                       WHEN EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                    WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                      AND INCEXCFLAG = 'EXC'
                                      AND DATALEVEL = 'GU'
                                      AND I.GU_ID = GU.GU_ID) THEN 'Y'
                       ELSE 'N' END GU_EXCLUDED,
                   CASE
                       WHEN EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                    WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                      AND INCEXCFLAG = 'EXC'
                                      AND DATALEVEL = 'PARTY'
                                      AND I.PARTY_ID = GU.CR_PARTY_ID) THEN 'Y'
                       ELSE 'N' END CR_PARTY_EXCLUDED,
                   CASE
                       WHEN EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                    WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                      AND INCEXCFLAG = 'EXC'
                                      AND DATALEVEL = 'SITE'
                                      AND SITE_USE_CODE = 'INSTALL_AT'
                                      AND COALESCE(I.PARTY_ID, I.CR_PARTY_ID, I.HQ_CR_PARTY_ID) = GU.CR_PARTY_ID) THEN 'Y'
                       ELSE 'N' END SITE_EXCLUDED,
                   CASE
                       WHEN NOT EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                        WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                          AND INCEXCFLAG = 'INC_ADD'
                                          AND INSTALL_AT_COUNTRY IS NOT NULL) THEN 'Y'
                       WHEN EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                    WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                      AND INCEXCFLAG = 'INC_ADD'
                                      AND INSTALL_AT_COUNTRY = GU.COUNTRY) THEN 'Y'
                       ELSE 'N' END INSTALL_COUNTRY_INCLUDED,
                   CASE
                       WHEN EXISTS (SELECT * FROM SERVICES_DB.SERVICES_IB_FBV.BV_N_IBSA_ACAT_INCLUXCLUATC_SETUP I
                                    WHERE I.CUSTOMER_ID IN ({ACAT_CUST_IDs})
                                      AND INCEXCFLAG = 'INC_ADD'
                                      AND INSTALL_AT_COUNTRY = GU.COUNTRY) THEN 'Y'
                       ELSE 'N' END INSTALL_COUNTRY_EXCLUDED
            FROM CPS_DB.CPS_DSCI_BR.CAM_DS_SITE_GU_DENORM GU
            WHERE GU_ID IN ({GU_IDs})
        )
        SELECT SITE_USE_ID
        FROM rules
        WHERE (GU_INCLUDED = 'Y' OR CAV_BU_INCLUDED = 'Y' OR SITE_INCLUDED = 'Y' OR CR_PARTY_INCLUDED = 'Y') -- included by at least 1
          AND (INSTALL_COUNTRY_EXCLUDED != 'Y') -- not excluded by country
          AND (INSTALL_COUNTRY_INCLUDED = 'Y')  -- affirmed as country in
          AND (GU_EXCLUDED <> 'Y' OR SITE_EXCLUDED <> 'Y' OR CR_PARTY_EXCLUDED <> 'Y')
    """

    return stmt


def fetch_metrics_stmt(GU_IDs):
    stmt = text("""
            SELECT * FROM DEMO_MASTER_SITE_CLUSTERS_METRICS WHERE GU_ID IN (:GU_IDs)
        """).bindparams(GU_IDs=GU_IDs)

    return stmt
