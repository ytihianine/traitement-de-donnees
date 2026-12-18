# Archivage S3

Ce DAG d'action dédié réalise l'archivage puis le nettoyage des fichiers S3 d'un
projet. Il est **partagé entre tous les projets** : le projet à traiter est porté
par le `conf` du run, transmis à l'exécution par les DAG ETL de la factory
(`create_etl_dag`) via un `TriggerDagRunOperator`.

Le DAG enchaîne, dans l'ordre :
1. `copy_s3_files` : archivage des fichiers temporaires vers leur destination finale ;
2. `del_s3_files` : suppression des fichiers sources et temporaires correspondants.

Un projet dont les emplacements ne sont pas des fichiers S3 est ignoré sans erreur.
Un déclenchement sans `conf` ne correspond à aucun projet : aucune donnée n'est traitée.

## Informations générales
| Information | Valeur |
| -------- | -------- |
| Fichier source     | `dags.py`     |
| Description | Archivage puis nettoyage des fichiers S3 d'un projet, déclenché par les DAG ETL |
| Fréquence d'exécution | Manuel (déclenché par les DAG ETL) |
| Fonctionnement | Automatisé |
| Propriétaires des données | MEF - SG - DSCI |
| Mise en place de la pipeline | MEF - SG - DSCI - LdT |

## Données
| Information | Valeur |
| -------- | -------- |
| Données sources | Fichiers S3 (MinIO) des projets |
| Données de sorties | Fichiers S3 archivés (MinIO) |
| Données sources archivées | Oui, MinIO |
| Structure des données sources | X |
| Structure des données de sortie | X |

## Configuration
| Information | Valeur |
| -------- | -------- |
| Variables | X |
| Connexions | minio_bucket_dsci |

## RGPD
| Information | Valeur |
| -------- | -------- |
| Déclaration nécessaire | Non |

<br />

Pour plus d'informations, rendez-vous [ici](https://forge.dgfip.finances.rie.gouv.fr/sg/dsci/lt/airflow-demo)
