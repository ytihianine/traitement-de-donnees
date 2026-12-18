# Design

## Context

See `proposal.md` — Why. `create_etl_dag` in `modules/infra/airflow/dag_factory.py` currently runs `dbt_build_models` inline in the ETL chain (line 161), between loading and marking the snapshot done. Nine ETL DAGs pass `dbt_project_subpath`. The project already solved the same "factory does too much" problem for S3 with the dedicated shared `s3_archivage` DAG (`dags/applications/s3_archivage/`), triggered via a `TriggerDagRunOperator` whose `conf` carries `nom_projet` and whose run is awaited with `wait_for_completion=True`.

Two differences vs S3 archiving must be handled: dbt also needs `dbt_project_subpath` and the target DB schema per project, and all of these currently come from the DAG `params` (`get_db_info`) and the factory parameter, not from the run `conf`.

## Goals / Non-Goals

**Goals:**
- A dedicated, project-agnostic `dbt_build` DAG, parameterized at runtime via `conf`.
- `create_etl_dag` triggers it at the end of its chain (after `update_projet_snapshot_status`, next to the S3 archive trigger) and waits for completion.
- Keep the `dbt_project_subpath` parameter on `create_etl_dag` so the 9 caller DAGs do not change.

**Non-Goals:**
- Not re-architecting the dbt profiles / connection setup; the existing `run_dbt_build` subprocess mechanism is reused.
- Not introducing one dbt DAG per project or per `dbt_project.yml` (a shared DAG is sufficient and matches the s3 precedent).

## Decisions

### D1. Shared `dbt_build` DAG, triggered with a richer `conf`
New package `dags/applications/dbt_build/` with `dags.py`, `config.py` and `tasks.py`, mirroring `s3_archivage`. The DAG runs `validate_dag_parameters` then the dbt build task. It is created with `create_dag(...)`, `dag_status=...`, and a static fallback `DBParams(prod_schema="dbt_build")` (like s3's `"unused"`) since the real schema arrives via `conf`.

The trigger `conf` carries:
- `nom_projet`: the project whose models to build (reused by `AirflowDagRepository.get_project_name`, which already reads `conf["nom_projet"]`).
- `dbt_project_subpath`: path to the dbt project relative to the repo root.
- DB schema: the project's `prod_schema`, taken from `definition.db_params`, so the shared DAG does not hardcode any project schema.

Alternative considered: one dbt DAG per dbt project or per caller. Rejected — a shared DAG better matches the s3 precedent and avoids a proliferation of near-identical DAG files.

### D2. dbt task resolves project context from `conf`
`dbt_build_models` (in `common_tasks/dbt/tasks.py`) is reworked to read `nom_projet`, `dbt_project_subpath` and the target schema from the run `conf` (via `context["dag_run"].conf`) instead of relying on the fixed DAG `params` for the schema and on a bound `project_dir_subpath`. The existing `run_dbt_build` subprocess execution, profile dir and `should_skip_task(..., feature_flag=FeatureFlags.DB)` guard are unchanged. The feature-flag / `DEV` skip is preserved.

### D3. Factory builds the trigger instead of running dbt inline
In `create_etl_dag`:
- Remove the `*([partial(dbt_build_models, ...)] if dbt_project_subpath else [])` entry from the chain.
- Keep `dbt_project_subpath` as a parameter and use it, when set, to emit a `trigger_dbt_build` `TriggerDagRunOperator` placed after `update_projet_snapshot_status` (next to the existing `trigger_s3_archivage`, before `delete_tmp_tables`), with `wait_for_completion=True`.
- `dbt_project_subpath` and the schema are serialized into the trigger `conf`.

Alternative considered: triggering at the old mid-chain position to preserve ordering. Rejected per the design decision that dbt moves to the end like S3 archiving (accepted behavioral change).

## Risks / Trade-offs

- [Behavior change] dbt now runs after the project snapshot is marked done instead of before. The snapshot may be flagged done while dbt is still building. → Accepted per scope; documented in the proposal as **BREAKING**. Downstream consumers that relied on the snapshot status implying models were built should be re-checked.
- [Schema resolution] A shared DAG reading the schema from a non-empty `conf` adds a small dependency on the run `conf`. → The factory owns the `conf` construction and it is validated in tests; a manual trigger without `conf` resolves schemas to the static placeholders and performs no meaningful build (same behaviour as s3 without `conf`).
- [Two triggers awaiting] The ETL run now awaits both the dbt DAG and the S3 archive DAG at the end. → Both run in the documented order near the end of the chain; overall run time increases only by the dbt build duration that already existed.
- [DB params required] `DagConfig.from_dag_context` / `get_db_info` require `tmp_schema`, though dbt only needs `prod_schema`. → The static fallback `DBParams` provides a valid default; the dbt task reads the real schema from `conf`.

## Migration Plan

Deploy the new `dbt_build` DAG and the updated `create_etl_dag` together. Because the 9 caller DAG files are unchanged, no per-project redeploy is needed. Mid-airflow-setup, ETL runs started with the old factory will still build dbt inline; once the new factory is live, runs use the dedicated DAG. Rollback: revert `dag_factory.py`, `dbt/tasks.py` and remove `dags/applications/dbt_build/`.
