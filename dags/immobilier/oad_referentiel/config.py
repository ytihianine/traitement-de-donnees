from modules.domain.pipeline.model import ExecutionOptions

dag_id_oad_ref = "outil_aide_diagnostic_referentiel"
nom_projet_oad_ref = "Outil aide diagnostic - référentiel"

execution_options = {
    "ref_typologie": ExecutionOptions(is_partitioned=False),
}
