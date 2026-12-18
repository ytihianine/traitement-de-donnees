# s3-file-archivage Specification

## Purpose

Fournit un archivage et un nettoyage homogènes des fichiers S3 d'un projet via un DAG dédié et paramétré par nom/identifiant de projet, déclenché par le DAG factory afin d'alléger la responsabilité de ce dernier.

## Requirements

### Requirement: Archivage et nettoyage S3 via un DAG dédié
Le système SHALL fournir un DAG dédié qui archive puis nettoie les fichiers S3 d'un projet. Ce DAG MUST être déclenchable avec le nom ou l'identifiant du projet à traiter, sans que ce projet soit figé dans la définition du DAG. Pour un projet donné, le DAG MUST d'abord copier les fichiers temporaires vers leur destination finale (`copy_s3_files`), puis supprimer les fichiers sources et temporaires correspondants (`del_s3_files`), dans cet ordre.

#### Scenario: Nettoyage après archivage
- **WHEN** le DAG S3 dédié est déclenché pour un projet avec l'archivage activé
- **THEN** le DAG copie les fichiers temporaires vers la destination finale
- **AND** ensuite uniquement, il supprime les fichiers sources et temporaires du projet
- **AND** un projet dont les emplacements ne sont pas des fichiers S3 est ignoré sans erreur

#### Scenario: Déclenchement partagé non figé
- **WHEN** le DAG S3 dédié est déclenché avec un nom/identifiant de projet transmis à l'exécution
- **THEN** le run traite le projet transmis, et le même DAG peut être déclenché pour un autre projet au run suivant

#### Scenario: Skip de l'archivage
- **WHEN** l'archivage S3 est désactivé pour le run (feature flag S3 inactif ou statut `DEV`)
- **THEN** le DAG S3 dédié n'effectue ni archivage ni suppression de fichiers

### Requirement: Déclenchement du DAG dédié par la factory ETL
La factory ETL (`create_etl_dag`) SHALL déclencher le DAG S3 dédié à la fin de sa chaîne, en lui transmettant le nom du projet traité, plutôt que d'exécuter l'archivage et le nettoyage en ligne dans le DAG ETL. Le run ETL MUST attendre la complétion du run du DAG S3 dédié avant de se terminer, afin de préserver l'ordonnancement actuel.

#### Scenario: Fin de chaîne ETL
- **WHEN** un run du DAG ETL atteint la fin de sa chaîne après la mise à jour du snapshot
- **THEN** la factory déclenche le DAG S3 dédié avec le nom du projet du run
- **AND** le run ETL attend la complétion du run du DAG S3 dédié

#### Scenario: Project sans étape d'archivage
- **WHEN** un DAG ETL déclare ne pas nécessiter d'archivage S3
- **THEN** la factory ne déclenche pas le DAG S3 dédié et le run se termine sans action S3
