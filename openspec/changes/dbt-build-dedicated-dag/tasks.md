# Tasks

## 1. Rework the dbt build task to resolve project context from `conf`

- [ ] 1.1 Update `modules/infra/airflow/common_tasks/dbt/tasks.py` so `dbt_build_models` (or a wrapper) reads `nom_projet`, `dbt_project_subpath` (dropping the bound `project_dir_subpath`) and the target `prod_schema` from the run `conf` instead of the fixed DAG `params`. Verify by running `env/bin/pytest modules/infra/airflow/common_tasks/dbt/` (and adding a unit test asserting the conf values are read into the dbt env).
- [ ] 1.2 Keep the existing `run_dbt_build` subprocess logic, profile/target dirs and the `should_skip_task(..., feature_flag=FeatureFlags.DB)` guard unchanged. Verify the dbt task still skips when the DB flag is inactive or status is `DEV`, via the existing/modified test.

## 2. Create the dedicated shared `dbt_build` DAG

- [ ] 2.1 Create `dags/applications/dbt_build/config.py` with `dag_id_dbt_build` and a static placeholder `nom_projet_dbt_build`, mirroring `dags/applications/s3_archivage/config.py`. Verify the file follows the s3 package layout.
- [ ] 2.2 Create `dags/applications/dbt_build/tasks.py` with a `trigger_dbt_build(nom_projet, dbt_project_subpath, prod_schema)` `TriggerDagRunOperator` that sets `trigger_dag_id=dag_id_dbt_build`, `conf={"nom_projet", "dbt_project_subpath", "prod_schema"}` and `wait_for_completion=True`. Verify via a unit test on the operator's `conf`, `trigger_dag_id` and `wait_for_completion`.
- [ ] 2.3 Create `dags/applications/dbt_build/dags.py` declaring `create_dag(...)` with `validate_dag_parameters` first then the dbt build task, `DagStatus.RUN`, a static fallback `DBParams(prod_schema="dbt_build")`, and DB feature flag enabled. Verify the DAG imports and registers under `dag_id_dbt_build`.
- [ ] 2.4 Add `dags/applications/dbt_build/README.md` following the template in `docs/configuration_projet.md` (in French). Verify the README documents the conf-parameterized trigger and the no-`conf` fallback behaviour.

## 3. Extract dbt from the ETL factory

- [ ] 3.1 In `modules/infra/airflow/dag_factory.py`, remove the inline `partial(dbt_build_models, ...)` step from `create_etl_dag`, keeping the `dbt_project_subpath` parameter. Verify `dbt_build_models` no longer appears anywhere in the built chain.
- [ ] 3.2 When `dbt_project_subpath` is set, append a `trigger_dbt_build` stage next to `trigger_s3_archivage` (after `update_projet_snapshot_status`, before `delete_tmp_tables`), passing `nom_projet=definition.nom_projet`, the sub-path and `definition.db_params.prod_schema`; emit nothing when unset. Verify by running `env/bin/pytest modules/infra/airflow/tests/test_dag_factory.py`.
- [ ] 3.3 Update `modules/infra/airflow/tests/test_dag_factory.py` so the expected linear order for a dbt-bearing ETL replaces `build_dimension_models` with `trigger_dbt_build` and asserts its `conf`/`trigger_dag_id`/`wait_for_completion`; keep a case asserting no dbt trigger when `dbt_project_subpath` is unset. Verify all factory tests pass.
- [ ] 3.4 Run the full affected test set: `env/bin/pytest modules/infra/airflow/tests modules/infra/airflow/common_tasks`. Verify everything passes.

## Workflow follow-up

- Run `make run-pre-commit` before finishing.
- Archive the change after the project's review requirements are satisfied.
- Verify the archived result.
