from pathlib import Path

from modules.domain.pipeline.model import ExecutionOptions

nom_projet_oad = "Outil aide diagnostic"
dag_id_oad = "outil_aide_diagnostic"
config_projet_subpath = Path("dags/immobilier/oad")

execution_options = {"oad_carac": ExecutionOptions(), "oad_indic": ExecutionOptions()}
