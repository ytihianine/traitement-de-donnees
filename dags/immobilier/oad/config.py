from pathlib import Path

from modules.domain.pipeline.model import ExecutionOptions, LoadStrategy

nom_projet_oad = "Outil aide diagnostic"
dag_id_oad = "outil_aide_diagnostic"
config_projet_subpath = Path("dags/sg/siep/mmsi/oad")

execution_options = {
    "accessibilite": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "accessibilite_detail": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "bacs": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "bails": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "biens": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "biens_gest": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "biens_occupants": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "couts": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "deet_energie_ges": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "effectif": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "etat_de_sante": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "exploitation": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "gestionnaires": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "localisation": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "note": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "oad_carac": ExecutionOptions(),
    "oad_indic": ExecutionOptions(),
    "proprietaire": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "reglementation": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "sites": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "strategie": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "surface": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "typologie": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
    "valeur": ExecutionOptions(
        load_strategy=LoadStrategy.APPEND,
    ),
}
