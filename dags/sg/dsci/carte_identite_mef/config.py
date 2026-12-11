from modules.domain.pipeline.model import ExecutionOptions, LoadStrategy

execution_options = {
    "budget_general": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "budget_ministere": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "budget_pilotable": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "budget_total": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "db_plafond_etpt": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "effectif_departements": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "effectif_direction": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "effectif_direction_perimetre": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "effectif_perimetre": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "election_resultat": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "engagement_agent": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "evolution_budget_mef": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "grist_doc": ExecutionOptions(is_partitioned=False),
    "masse_salariale": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "montant_intervention_invest": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "plafond_etpt": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "taux_participation": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "teletravail": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "teletravail_frequence": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
    "teletravail_opinion": ExecutionOptions(is_partitioned=False, load_strategy=LoadStrategy.FULL_LOAD),
}
