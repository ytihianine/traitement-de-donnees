"""Configuration du DAG dédié au build des modèles dbt des projets."""

# Identifiant Airflow du DAG dédié, déclenché par la factory ETL.
dag_id_dbt_build = "dbt_build"

# Valeur statique par défaut du paramètre `nom_projet`. Le DAG étant partagé entre
# les projets, cette valeur est remplacée à l'exécution par la valeur portée par le
# `conf` du run (voir `AirflowDagRepository.get_project_name`), qui transmet aussi le
# projet dbt et le schéma cible. Un déclenchement sans `conf` ne désigne aucun projet
# dbt : aucun modèle n'est alors construit.
nom_projet_dbt_build = "Build dbt"
