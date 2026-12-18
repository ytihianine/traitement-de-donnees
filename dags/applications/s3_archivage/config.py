"""Configuration du DAG dédié d'archivage et de nettoyage des fichiers S3."""

# Identifiant Airflow du DAG dédié, déclenché par la factory ETL.
dag_id_s3_archivage = "s3_archivage"

# Valeur statique par défaut du paramètre `nom_projet`. Le DAG étant partagé entre
# les projets, cette valeur est remplacée à l'exécution par la valeur portée par le
# `conf` du run (voir `AirflowDagRepository.get_project_name`). Un déclenchement sans
# `conf` ne correspond à aucun projet : aucune donnée n'est alors traitée.
nom_projet_s3_archivage = "Archivage S3"
