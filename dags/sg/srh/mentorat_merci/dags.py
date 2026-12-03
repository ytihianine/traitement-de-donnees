from functools import partial

from dags.sg.srh.mentorat_merci.config import (
    execution_options,
)
from dags.sg.srh.mentorat_merci.tasks import (
    agent_inscrit,
    generer_binomes,
)
from modules.domain.dag.model import DagStatus, DBParams, FeatureFlagsEnable
from modules.infra.airflow.common_tasks.s3 import copy_s3_files, del_s3_files, looking_for_files
from modules.infra.airflow.common_tasks.validation import validate_dag_parameters
from modules.infra.airflow.dag_factory import DagDefinition, create_dag

nom_projet = "Mentorat MERCI"

create_dag(
    definition=DagDefinition(
        dag_id="mentorat_merci",
        nom_projet=nom_projet,
        schedule="*/15 8-19 * * 1-5",
        tags=("SRH", "Mentorat MERCI"),
        description="Génération de binômes pour le session Mentorat MERCI",
        dag_status=DagStatus.RUN,
        db_params=DBParams(prod_schema="unused"),
        feature_flags=FeatureFlagsEnable(db=False, mail=True, s3=True, convert_files=False, download_grist_doc=False),
    ),
    steps=[
        validate_dag_parameters,
        partial(looking_for_files, nom_projet=nom_projet),
        agent_inscrit,
        generer_binomes,
        partial(copy_s3_files, execution_options=execution_options),
        partial(del_s3_files, execution_options=execution_options),
    ],
)
