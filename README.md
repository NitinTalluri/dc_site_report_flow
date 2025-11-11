**create_site_report** is a flow triggered from /api/v2/workflows/lookups/site-report endpoint.
This flow generates site report

### Prefect Deployment

#### Dev

```bash
uv lock --upgrade-package common-prefect-next && uv sync --all-extras
uv run prefect --no-prompt deploy --prefect-file ./prefect.dev.yaml --all 
```

#### Prod

```bash
uv lock --upgrade-package common-prefect-next && uv sync --all-extras
uv run prefect --no-prompt deploy --prefect-file ./prefect.yaml --all 
```


### Logging
To ensure logs from `dc_site_report_flow` appear, include PREFECT_LOGGING_EXTRA_LOGGERS: dc_site_report in the deployment
If using common_prefect_next, snowflake logging is already included in the base image

