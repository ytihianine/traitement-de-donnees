create schema if not exists siep;

create table if not exists siep.consommations_mensualisees (
    code_bat_ter BIGINT NOT NULL,

    import_timestamp TIMESTAMP NOT NULL,
    snapshot_id UUID NOT NULL,
    snapshot_id_parent UUID NULL,
    PRIMARY KEY (code_bat_ter, import_timestamp)
) PARTITION BY RANGE (import_timestamp);

create table if not exists siep.informations_sur_les_batiments (
    code_bat_ter BIGINT NOT NULL,

    import_timestamp TIMESTAMP NOT NULL,
    snapshot_id UUID NOT NULL,
    snapshot_id_parent UUID NULL,
    PRIMARY KEY (code_bat_ter, import_timestamp)
) PARTITION BY RANGE (import_timestamp);
