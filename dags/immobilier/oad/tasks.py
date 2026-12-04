from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import task_group
from airflow.sdk.bases.operator import chain
from dags.immobilier.api_operat.config import dag_id_operat
from dags.immobilier.eligibilite_fcu.config import dag_id_fcu
from dags.immobilier.georisques.config import dag_id_georisque
from dags.immobilier.oad import config, process
from modules.domain.dataset.model import Dataset
from modules.domain.pipeline.model import PipelineDescriptor
from modules.infra.airflow.task import create_task


@task_group
def source_oad() -> None:
    oad_carac = create_task(
        pipeline=PipelineDescriptor(
            input_datasets=(Dataset("oad_carac"),),
            output_dataset=Dataset("oad_carac"),
            operation=process.process_oad_carac,
            add_metadata=False,
        ),
        execution_options=config.execution_options,
    )

    oad_indic = create_task(
        pipeline=PipelineDescriptor(
            input_datasets=(Dataset("oad_indic"),),
            output_dataset=Dataset("oad_indic"),
            operation=process.process_oad_indic,
            use_input_results_as_operation_args=False,
            add_metadata=True,
        ),
        execution_options=config.execution_options,
    )

    chain(
        [
            oad_carac(),
            oad_indic(),
        ],
    )


@task_group
def trigger_linked_dags() -> None:
    trigger_fcu_dag = TriggerDagRunOperator(
        task_id="trigger_fcu_dag",
        trigger_dag_id=dag_id_fcu,
    )
    trigger_georisques_dag = TriggerDagRunOperator(
        task_id="trigger_georisques_dag",
        trigger_dag_id=dag_id_georisque,
    )
    trigger_operat_dag = TriggerDagRunOperator(
        task_id="trigger_operat_dag",
        trigger_dag_id=dag_id_operat,
    )

    chain([trigger_fcu_dag, trigger_georisques_dag, trigger_operat_dag])
