from dags.immobilier.oad.config import nom_projet_oad
from dags.immobilier.oad_referentiel.config import dag_id_oad_ref, execution_options, nom_projet_oad_ref
from dags.immobilier.oad_referentiel.tasks import ref_typologie
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.dag_factory import DagDefinition, EtlSource, create_etl_dag

create_etl_dag(
    definition=DagDefinition(
        dag_id=dag_id_oad_ref,
        nom_projet=nom_projet_oad_ref,
        schedule=None,
        tags=("DEV", "SG", "SIEP", "MMSI", "OAD"),
        description="Traitement des référentiels issus de l'OAD.",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="siep"),
        feature_flags=FeatureFlagsEnable(db=True, mail=False, s3=True, convert_files=False, download_grist_doc=False),
    ),
    execution_options=execution_options,
    source=EtlSource.S3_FILES,
    processing_tasks=[ref_typologie],
    nom_projet_parent=nom_projet_oad,
    refresh_materialized_views=True,
)
