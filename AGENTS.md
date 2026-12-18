# AGENTS.md

## Project Map

- `dags/` contains the Airflow DAGs, grouped by domain or owner.
- `dags/dag_verification/` is a manual smoke-test DAG for the infra adapters.
- A DAG package holds `dags.py`, `config.py`, `process.py`, `tasks.py`, `README.md` and `sql/` (table DDL). Optional: `actions.py` (non-data actions), `enums.py`, `types.py`, `tests/`, and a dbt project (`dbt_project.yml` + `models/`).
- `dags/sg/dsci/demo/` is the reference pipeline (Grist → tmp tables → prod → dbt).
- Shared code lives in `modules/`:
  - `domain/`: models for `dag` (`DagStatus`, `DBParams`, `FeatureFlagsEnable`, `FeatureFlags`), `dataset`, `pipeline` (`PipelineDescriptor`, `ExecutionOptions`, `LoadStrategy`, `PartitionTimePeriod`) and `projet`.
  - `application/pipeline.py`: `PipelineRunner` (read → transform → export).
  - `infra/`: adapters for `airflow`, `database`, `file_system`, `catalog` (Iceberg/Polaris), `grist`, `http_client`, `mails`, `superset`, `yaml`. Reusable Airflow tasks are in `infra/airflow/common_tasks/` (`validation`, `grist`, `sql`, `s3`, `projet`, `dbt`).
  - `generic_processing/`: reusable pandas helpers (`dates`, `text`, `number`, `structures`).
  - `constants.py`: default connection IDs, S3 bucket, service hosts, `PARIS_TZ`, feature-flag messages and `get_root_folder()`. With `AIRFLOW_HOME` set, the root is `$AIRFLOW_HOME/dags/repo`; otherwise it falls back to the repo root.
  - `containers.py`: default repository instances (`DEFAULT_DAG_REPO`, `DEFAULT_PROJET_REPO`, ...) injected as task defaults.
- `scripts/`: standalone utilities (DB partitions/snapshots/loads, dbt, Grist webhooks, catalogs), configured through `scripts/.env` and per-folder `config.yaml`.
- `docs/`: project documentation, in French.
- `.agents/skills/`: agent skills (`write-code`, `write-docs`, `python-anti-patterns`).
- Imports are absolute from the repo root: `from dags.immobilier.pac_rcu import config`, `from modules.infra.airflow.task import create_task`.

## Commands

- `make setup-dev-env` is the canonical setup path. It runs `duplicate-examples`, creates the `env/` venv, installs `uv` and the `pyproject.toml` dependency groups (`default`, `airflow`, `airflow-providers`, `dev`, `iceberg`), installs pre-commit hooks, and sets a global git credential helper.
- `make help` lists the available make targets.
- `make duplicate-examples` copies `scripts/example.env` to `scripts/.env` and every `config_example.yaml` under `scripts/` to `config.yaml`, skipping files that already exist.
- `make install-sys-packages` runs `sudo apt` interactively; ask before running it.
- `make clean` only removes Python caches and build artefacts.
- `make run-complexipy` writes a cognitive-complexity report.
- Run `make run-pre-commit` (or `pre-commit run --all-files`) before finishing. Hooks come from `.pre-commit-config.yaml`: `trailing-whitespace` and `end-of-file-fixer` (both skip `.md`), `check-yaml`, `check-added-large-files`, `black`, and `ruff --fix`. Black and ruff use line length 120 and target py312. CI runs the same hooks on PRs to `main`.
- Tests sit next to the code (`dags/**/tests/`, `modules/**/tests/`); there is no top-level `tests/` directory. Run them by path: `env/bin/pytest dags/immobilier/api_operat/tests`.

## DAG Rules

- Follow `docs/convention.md` and `docs/dags.md` for DAG layout, naming, S3 paths and SQL table structure.
- Declare new DAGs with the factory in `modules/infra/airflow/dag_factory.py`: `create_etl_dag(definition=DagDefinition(...), execution_options=..., processing_tasks=[...], source=EtlSource.GRIST | EtlSource.S3_FILES | EtlSource.NONE, dbt_project_subpath=..., nom_projet_parent=..., refresh_materialized_views=..., final_tasks=[...])` for every DAG that loads data into Postgres, `create_dag(definition=..., steps=[...])` for action DAGs (backups, cleanup, Superset) and the Iceberg pipeline. Steps are zero-arg callables (`@task`, `@task_group`, `create_task(...)`, `functools.partial`) passed uncalled; a nested list is a parallel stage. `dags/sg/dsci/demo/dags.py` is the reference. Fall back to `@dag` only when steps cannot express the structure.
- `DagDefinition.dag_status` defaults to `DagStatus.DEV`: pass `dag_status=DagStatus.RUN` for a DAG that must process data.
- Keep `validate_dag_parameters()` as the first task and `on_failure_callback=create_send_mail_callback(mail_status=MailStatus.ERROR)` on the DAG. Both factories add the failure callback; `create_etl_dag` adds `validate_dag_parameters`, `create_dag` runs only the steps it is given, so list `validate_dag_parameters` first. Do not remove them from `@dag` DAGs.
- `create_etl_dag` runs `ensure_partition` only when a dataset of `execution_options` is partitioned; declare tables without `PARTITION BY` in their DDL with `ExecutionOptions(is_partitioned=False)`.
- `@dag` DAGs are configured with `create_default_args()` and `create_dag_params(nom_projet=..., dag_status=..., db_params=DBParams(...), feature_flags=FeatureFlagsEnable(...))`. `db_params` must not be `None`: `validate_dag_parameters()` rejects it at runtime.
- `nom_projet` must match a project registered in the configuration DB (`dim_projet`, loaded by `dags/applications/configuration_projets/`).
- `FeatureFlagsEnable` (`db`, `mail`, `s3`, `convert_files`, `download_grist_doc`, all required) toggles behavior without code changes. The common tasks check flags via `should_skip_task(context, FeatureFlags.X)` from `modules.infra.airflow.dag`, which also skips everything when `dag_status=DagStatus.DEV`. Use it in custom tasks that touch the DB, S3 or mail.
- Data transforms: write pure `DataFrame -> DataFrame` functions in `process.py`, wrap them in a `PipelineDescriptor` and `create_task(...)` in `tasks.py`, and give every dataset an `ExecutionOptions` entry in `config.execution_options`, keyed by dataset name. Grist tables go through `generic_grist_processing`.
- Reuse the common SQL/S3 tasks (`create_projet_snapshot`, `create_tmp_tables`, `ensure_partition`, `copy_tmp_table_to_real_table`, `delete_tmp_tables`, `update_projet_snapshot_status`, `copy_s3_files`, `del_s3_files`) instead of writing load logic.
- dbt: the project's `dbt_project.yml` uses `profile: 'generic'` (defined in `modules/infra/airflow/common_tasks/dbt/profiles.yml`). Pass `dbt_project_subpath=config.config_projet_subpath` (a `Path("dags/...")` relative to the repo root) to `create_etl_dag`: it triggers the shared `dags/applications/dbt_build/` DAG at the end of the chain with `conf={"nom_projet", "dbt_project_subpath", "prod_schema"}` and waits for it; `dbt_build_models` reads that `conf`. `dags/immobilier/` shares one dbt project across its pipelines. dbt `target/` and `logs/` are gitignored.
- Use `modules/constants.py` for connection IDs and hosts instead of hardcoding them.
- Keep pipeline-specific SQL, dbt models and processing in the DAG package unless the code is reused elsewhere.
- Each DAG package `README.md` follows the template in `docs/configuration_projet.md`.

## Conventions

- Docs, READMEs and DAG descriptions are written in French.
- Commit messages and PR titles follow Conventional Commits with a path-like scope, e.g. `fix(dags/pac_rcu): ...`, `fix(infra/db): ...`.

## Source Of Truth

- If prose (including `README.md` and `docs/`) conflicts with executable config, trust `Makefile`, `pyproject.toml`, and `.pre-commit-config.yaml`.
- For focused verification, run `pytest` against the affected test file or package.
