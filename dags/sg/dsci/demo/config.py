from pathlib import Path

from modules.domain.pipeline.model import ExecutionOptions

execution_options = {
    "grist_doc": ExecutionOptions(),
    "demande": ExecutionOptions(),
    "equipe": ExecutionOptions(),
    # Référentiels
    "ref_direction": ExecutionOptions(),
    "ref_type_demande": ExecutionOptions(),
}

# Variables
dag_id_demo = "demo_traitement_donnees"
projet_demo = "Démo traitement données"
config_projet_subpath = Path("dags/sg/dsci/demo")
