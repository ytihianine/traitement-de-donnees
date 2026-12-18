# Build dbt

Ce DAG d'action dédié exécute le build (`dbt build`) des modèles dbt d'un projet.
Il est **partagé entre tous les projets** : rien n'est figé dans sa définition, le
projet à traiter est porté par le `conf` du run, transmis à l'exécution par les DAG
ETL de la factory (`create_etl_dag`) via un `TriggerDagRunOperator`.

Le `conf` du run contient :
| Clé | Description |
| -------- | -------- |
| `nom_projet` | Nom du projet, tel que déclaré dans `dim_projet` |
| `dbt_project_subpath` | Chemin du projet dbt relatif à la racine du dépôt (ex : `dags/sg/dsci/demo`) |
| `prod_schema` | Schéma de production du projet, dans lequel les modèles sont construits |

Exemple de `conf` pour un déclenchement manuel :
```json
{"nom_projet": "Projet démo", "dbt_project_subpath": "dags/sg/dsci/demo", "prod_schema": "demo"}
```

Le DAG enchaîne, dans l'ordre :
1. `validate_dag_parameters` : validation des paramètres du DAG ;
2. `build_dimension_models` : `dbt build` du projet dbt transmis, dans le schéma transmis.

Comportements particuliers :
- Un déclenchement **sans `conf`** (ou sans `dbt_project_subpath`) ne désigne aucun
  projet dbt : aucun modèle n'est construit et le run se termine sans erreur. Les
  valeurs statiques du DAG (`nom_projet="Build dbt"`, `prod_schema="dbt_build"`) ne
  servent que de secours et ne correspondent à aucun projet.
- Un `conf` qui transmet `dbt_project_subpath` sans `prod_schema` fait échouer le run.
- Le build est ignoré si le DAG est en statut `DEV` ou si le feature flag `db` est désactivé.
- Un seul run à la fois (`max_active_runs=1`) : les déclenchements simultanés sont mis en file d'attente.
- Le DAG ETL attend la fin du build (`wait_for_completion=True`) : un échec du build fait échouer le run ETL.

## Informations générales
| Information | Valeur |
| -------- | -------- |
| Fichier source     | `dags.py`     |
| Description | Build des modèles dbt d'un projet, déclenché par les DAG ETL |
| Fréquence d'exécution | Manuel (déclenché par les DAG ETL) |
| Fonctionnement | Automatisé |
| Propriétaires des données | MEF - SG - DSCI |
| Mise en place de la pipeline | MEF - SG - DSCI - LdT |

## Données
| Information | Valeur |
| -------- | -------- |
| Données sources | Tables de production du projet (Postgres) |
| Données de sorties | Modèles dbt du projet (Postgres, schéma `prod_schema` transmis) |
| Données sources archivées | Non |
| Structure des données sources | X |
| Structure des données de sortie | Modèles du projet dbt (`models/` du `dbt_project_subpath` transmis) |

## Configuration
| Information | Valeur |
| -------- | -------- |
| Variables | X |
| Connexions | db_data_store |

## RGPD
| Information | Valeur |
| -------- | -------- |
| Déclaration nécessaire | Non |

<br />

Pour plus d'informations, rendez-vous [ici](https://forge.dgfip.finances.rie.gouv.fr/sg/dsci/lt/airflow-demo)
