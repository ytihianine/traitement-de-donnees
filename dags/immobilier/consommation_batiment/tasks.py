from airflow.sdk import task_group
from airflow.sdk.bases.operator import chain
from dags.immobilier.consommation_batiment import config, process
from modules.domain.dataset.model import Dataset
from modules.domain.pipeline.model import PipelineDescriptor
from modules.infra.airflow.task import create_task


@task_group
def source_osfi() -> None:
    consommations_mensualisees = create_task(
        pipeline=PipelineDescriptor(
            input_datasets=(Dataset(name="consommations_mensualisees"),),
            output_dataset=Dataset(name="consommations_mensualisees"),
            operation=process.process_consommations_mensualisees,
            use_input_results_as_operation_args=True,
            add_metadata=True,
        ),
        execution_options=config.execution_options,
    )

    informations_sur_les_batiments = create_task(
        pipeline=PipelineDescriptor(
            input_datasets=(Dataset(name="informations_sur_les_batiments"),),
            output_dataset=Dataset(name="informations_sur_les_batiments"),
            operation=process.process_informations_sur_les_batiments,
            use_input_results_as_operation_args=True,
            add_metadata=True,
        ),
        execution_options=config.execution_options,
    )

    chain(
        [
            consommations_mensualisees(),
            informations_sur_les_batiments(),
        ]
    )
