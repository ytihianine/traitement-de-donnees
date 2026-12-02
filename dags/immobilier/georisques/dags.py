from dags.immobilier.config import config_projet_subpath
from dags.immobilier.georisques.config import (
    dag_id_georisque,
    execution_options,
    nom_projet_georisque,
)
from dags.immobilier.georisques.task import georisques_group
from dags.immobilier.oad.config import nom_projet_oad
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

create_etl_dag(
    definition=DagDefinition(
        dag_id=dag_id_georisque,
        nom_projet=nom_projet_georisque,
        schedule=None,
        tags=("SG", "SIEP", "PRODUCTION", "BATIMENT", "GEORISQUES"),
        description="Pipeline qui check pour chaque bâtiment les géorisques associés",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="siep"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=False, download_grist_doc=False),
        mail_on_success=True,
    ),
    execution_options=execution_options,
    source=EtlSource.NONE,
    processing_tasks=[georisques_group],
    nom_projet_parent=nom_projet_oad,
    dbt_project_subpath=config_projet_subpath,
)
