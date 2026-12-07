from pathlib import Path

from modules.domain.pipeline.model import ExecutionOptions

dag_id_osfi = "consommation_des_batiments"
config_projet_subpath = Path("dags/immobilier/consommation_batiment")
nom_projet_osfi = "Consommation des bâtiments"

execution_options = {
    "consommations_mensualisees": ExecutionOptions(),
    "informations_sur_les_batiments": ExecutionOptions(read_options={"sheet_name": 0}),
}
