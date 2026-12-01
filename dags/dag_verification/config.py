from modules.domain.pipeline.model import ExecutionOptions, PartitionTimePeriod

nom_projet = "Configuration des projets"
nom_projet_test = "Configuration des projets"

execution_options = {
    "service": ExecutionOptions(
        is_partitioned=False,
    ),
    "direction": ExecutionOptions(
        is_partitioned=True,
        partition_period=PartitionTimePeriod.MONTH,
    ),
}
