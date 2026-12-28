# jobs/

Standalone job entrypoints. The Cloud Run jobs are defined by `Dockerfile`s in
`services/` (orders-extractor, file-generator) and `scripts/Dockerfile.bq_loader`;
their entrypoints live next to the code:

- **file-generator** → `services/file_generator/app/generator.py` (`python -m app.generator`)
- **orders-extractor** → `services/orders_extractor/app/main.py` (`python -m app.main`)
- **bq-loader** → `scripts/bq_load.py`
- **spark transform** → `spark/transform_job.py` (submitted to Dataproc Serverless)

This directory documents the boundary so the repo layout matches the brief's
suggested layout. Nothing executes from here.
