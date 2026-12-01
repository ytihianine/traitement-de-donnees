from modules.domain.pipeline.model import ExecutionOptions

execution_options = {
    "grist_doc": ExecutionOptions(),
    # Référentiels
    "ref_base_remuneration": ExecutionOptions(),
    "ref_base_revalorisation": ExecutionOptions(),
    "ref_niveau_diplome": ExecutionOptions(),
    "ref_valeur_point_indice": ExecutionOptions(),
    "ref_categorie_ecole": ExecutionOptions(),
    "ref_libelle_diplome": ExecutionOptions(),
    "ref_position": ExecutionOptions(),
    "ref_fonction_dge": ExecutionOptions(),
    # Sources Grist
    "agent": ExecutionOptions(),
    "agent_diplome": ExecutionOptions(),
    "agent_revalorisation": ExecutionOptions(),
    "agent_revalorisation_proposition": ExecutionOptions(),
    "agent_contrat_complement": ExecutionOptions(),
    "agent_remuneration_complement": ExecutionOptions(),
    "agent_experience_pro": ExecutionOptions(),
    # Load to Grist (disabled)
    "get_agent_db": ExecutionOptions(),
    "load_agent": ExecutionOptions(),
}
