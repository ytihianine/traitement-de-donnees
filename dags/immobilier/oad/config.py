from pathlib import Path

from modules.domain.pipeline.model import ExecutionOptions

nom_projet_oad = "Outil aide diagnostic"
dag_id_oad = "outil_aide_diagnostic"
config_projet_subpath = Path("dags/immobilier/oad")

execution_options = {
    "accessibilite": ExecutionOptions(),
    "accessibilite_detail": ExecutionOptions(),
    "bacs": ExecutionOptions(),
    "bails": ExecutionOptions(),
    "biens": ExecutionOptions(),
    "biens_gest": ExecutionOptions(),
    "biens_occupants": ExecutionOptions(),
    "couts": ExecutionOptions(),
    "deet_energie_ges": ExecutionOptions(),
    "effectif": ExecutionOptions(),
    "etat_de_sante": ExecutionOptions(),
    "exploitation": ExecutionOptions(),
    "gestionnaires": ExecutionOptions(),
    "localisation": ExecutionOptions(),
    "note": ExecutionOptions(),
    "oad_carac": ExecutionOptions(),
    "oad_indic": ExecutionOptions(),
    "proprietaire": ExecutionOptions(),
    "reglementation": ExecutionOptions(),
    "sites": ExecutionOptions(),
    "strategie": ExecutionOptions(),
    "surface": ExecutionOptions(),
    "typologie": ExecutionOptions(),
    "valeur": ExecutionOptions(),
}
