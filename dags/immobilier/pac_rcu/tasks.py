from airflow.sdk import task_group
from airflow.sdk.bases.operator import chain
from dags.immobilier.pac_rcu import config, process
from modules.domain.dataset.model import Dataset
from modules.domain.pipeline.model import PipelineDescriptor
from modules.infra.airflow.task import create_task


@task_group(group_id="source_files")
def source_files() -> None:
    suivi_pac_rcu = create_task(
        pipeline=PipelineDescriptor(
            input_datasets=(Dataset("suivi_pac_rcu"),),
            output_dataset=Dataset("suivi_pac_rcu"),
            operation=process.process_suivi_pac_rcu,
            use_input_results_as_operation_args=True,
            add_metadata=True,
        ),
        execution_options=config.execution_options,
    )

    chain([suivi_pac_rcu()])
