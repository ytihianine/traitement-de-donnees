# Proposal

## Why

`create_etl_dag` in `modules/infra/airflow/dag_factory.py` builds the entire ETL chain inline, including the dbt model build (line 161). That makes the factory responsible for too much: it both orchestrates the data loading and executes the dbt build itself. S3 archiving was already extracted into a dedicated shared DAG (`s3_archivage`) for exactly this reason; dbt should follow the same pattern so each concern lives in its own DAG.

## What Changes

- Extract the dbt model build out of the ETL chain and into a new dedicated shared dbt DAG.
- The new dbt DAG is not tied to any project in its definition: it is parameterized at runtime via the run `conf` (`nom_projet`, `dbt_project_subpath` and the DB schema), mirroring the existing `s3_archivage` DAG.
- `create_etl_dag` stops running `dbt_build_models` inline and instead triggers the dedicated dbt DAG at the end of its chain (like the S3 archive trigger), with `wait_for_completion=True` so the run only finishes once dbt has built the models.
- The existing `dbt_project_subpath` parameter of `create_etl_dag` is kept and is used to build the trigger's `conf`.
- Existing ETL DAG files that pass `dbt_project_subpath` remain unchanged.
- **BREAKING** (behavioral): dbt model build no longer runs mid-chain before the project snapshot is marked as done; it runs at the end of the ETL chain, after the snapshot status update, like S3 archiving.

## Capabilities

### New Capabilities
- `dbt-model-build`: Provides a homogeneous build of a project's dbt models via a dedicated shared DAG, parameterized by project and dbt sub-path at runtime and triggered by the ETL factory so the DAG factory no longer executes dbt itself.

### Modified Capabilities
- (none)

## Impact

- `modules/infra/airflow/dag_factory.py`: remove the inline `dbt_build_models` step; add a `trigger_dbt_build` operator placed at the end of the chain.
- `modules/infra/airflow/common_tasks/dbt/tasks.py`: `dbt_build_models` (or a new task) must resolve the project, sub-path and DB schema from the run `conf` instead of from fixed DAG params.
- New dedicated DAG package under `dags/applications/dbt_build/` (DAG, config, tasks), parallel to `dags/applications/s3_archivage/`.
- `modules/infra/airflow/tests/test_dag_factory.py`: update the expected ETL task order to replace the inline `build_dimension_models` task with a `trigger_dbt_build` step; add conf assertions.
- `modules/domain/dag/model.py` / `modules/infra/airflow/dag.py`: if needed, allow the DB schema (`DBParams`) to be carried through the trigger `conf` so the shared dbt DAG resolves it per project.
- Affected DAG files: none of the 9 callers change, since they keep passing `dbt_project_subpath`.
