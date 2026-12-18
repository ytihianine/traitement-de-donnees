# dbt-model-build Specification

## Purpose

Provides a homogeneous build of a project's dbt models via a dedicated shared DAG, parameterized by project and dbt sub-path at runtime and triggered by the ETL factory so the DAG factory no longer executes dbt itself.

## Requirements

### Requirement: Build des modèles dbt via un DAG dédié
Le système SHALL fournir un DAG dédié qui exécute le build (`dbt build`) des modèles dbt d'un projet. Ce DAG MUST être déclenchable avec le nom/identifiant du projet et le sous-chemin du projet dbt à traiter, transmis à l'exécution, sans que ces valeurs soient figées dans la définition du DAG. Le DAG dédié MUST déterminer le schéma de base de données cible à partir du projet transmis et exécuter le build des modèles dans ce schéma.

#### Scenario: Build dbt pour un projet transmis
- **WHEN** le DAG dbt dédié est déclenché avec un nom/identifiant de projet et un sous-chemin de projet dbt transmis à l'exécution
- **THEN** le DAG exécute `dbt build` sur le projet dbt correspondant, dans le schéma de production du projet transmis
- **AND** le même DAG peut être déclenché pour un autre projet ou un autre sous-chemin dbt au run suivant

#### Scenario: Skip du build dbt
- **WHEN** le build dbt est désactivé pour le run (feature flag base de données inactif ou statut `DEV`)
- **THEN** le DAG dédié n'exécute aucun build de modèles

### Requirement: Déclenchement du DAG dbt dédié par la factory ETL
La factory ETL (`create_etl_dag`) SHALL déclencher le DAG dbt dédié à la fin de sa chaîne, en lui transmettant le nom du projet traité, le sous-chemin du projet dbt et le schéma de base de données cible, plutôt que d'exécuter le build dbt en ligne dans le DAG ETL. Le run ETL MUST attendre la complétion du run du DAG dbt dédié avant de se terminer, afin de garantir que les modèles sont construits avant la clôture du run.

#### Scenario: Fin de chaîne ETL
- **WHEN** un run du DAG ETL avec un projet dbt atteint la fin de sa chaîne après la mise à jour du snapshot
- **THEN** la factory déclenche le DAG dbt dédié avec le nom du projet du run et le sous-chemin dbt déclaré
- **AND** le run ETL attend la complétion du run du DAG dbt dédié

#### Scenario: Projet sans build dbt
- **WHEN** un DAG ETL ne déclare pas de projet dbt
- **THEN** la factory ne déclenche pas le DAG dbt dédié et le run se termine sans build de modèles
