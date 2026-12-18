# Design

## Context

Les modèles dbt `conf_projet` (`dags/applications/configuration_projets/models/marts/`) renvoient actuellement toutes les lignes de tous les snapshots ; la sélection du dernier snapshot est rejouée dans chaque requête de lecture (`modules/infra/database/repository/projet.py` et `dataset_context.py`) via `import_timestamp = MAX(...)` par projet. Cf. `proposal.md` pour la motivation.

Contraintes observées :
- Le snapshot terminé est identifié dans `versioning.snapshot` (`is_dag_completed`), dont le `id_projet` référence la ligne `Configuration des projets` de `conf_projet.projet`.
- Dans `create_etl_dag`, l'ordre est : `dbt build` puis `update_projet_snapshot_status`. Le snapshot du run courant n'est donc pas encore `is_dag_completed = true` au moment du build.
- `versioning` est un schéma fixe de la base Postgres (non copié dans le schéma de build dbt, contrairement aux tables `conf_projets` qui utilisent `{{ target.schema }}`).
- Les dimensionnels sont matérialisés (`+materialized: table`) et construits dans le schéma temporaire avant copie vers le schéma prod.

## Goals / Non-Goals

**Goals:**
- Centraliser le filtrage "dernier snapshot terminé" dans les modèles dbt (`dim_*` + `source_fichier`) via une règle unique et partagée.
- Retirer le filtrage `MAX(import_timestamp)` désormais redondant des requêtes de lecture.
- Aucun changement de schéma des tables de sortie.

**Non-Goals:**
- Modifier la logique de snapshot / versioning (`versioning.snapshot`, `create_projet_metadata`, `update_projet_snapshot_status`).
- Modifier les modèles dbt des autres DAGs.
- Modifier l'ordre des tâches de `create_etl_dag`.
- Supprimer les colonnes `snapshot_id`, `snapshot_id_parent`, `import_timestamp` des dimensionnels.

## Decisions

### 1. Règle unique du dernier snapshot terminé via une macro dbt
Créer `dags/applications/configuration_projets/models/macros/latest_completed_snapshot.sql` exposant une macro `latest_completed_import_timestamp()` qui renvoie une sous-requête scalaire :

```sql
(
  select max(s.import_timestamp)
  from {{ source('versioning', 'snapshot') }} as s
  join {{ source('conf_projets', 'projet') }} as cp
    on cp.id_projet = s.id_projet
  where cp.projet = 'Configuration des projets'
    and s.is_dag_completed
)
```

Chaque modèle applique ensuite `where p.import_timestamp = {{ latest_completed_import_timestamp() }}`.

**Rationale** : une source de vérité unique évite la dérive entre les 7 modèles (principe DRY/abstraction). Alternative écartée : dupliquer le CTE dans chaque modèle (risque de divergence) ; ou un modèle éphémère `ref()` (ajoute un artefact intermédiaire, moins explicite pour un simple filtre scalaire).

**Scoping** : on restreint le snapshot au projet de configuration (`projet = 'Configuration des projets'`, nom cohérent avec `nom_projet` de `dags.py`) car `versioning.snapshot` contient aussi les snapshots d'autres DAGs. La valeur de l'`import_timestamp` ainsi obtenue est commune à toutes les lignes du snapshot (tous les projets de la configuration).

### 2. Exposer `versioning.snapshot` comme source dbt
Ajouter à `models/marts/sources.yml` une source avec un schéma **littéral** `versioning` (et non `{{ target.schema }}`), puisque `versioning.snapshot` vit dans le schéma fixe de la base et n'est pas copié dans le schéma de build :

```yaml
- name: versioning
  schema: versioning
  tables:
    - name: snapshot
```

**Rationale** : dbt accède à `versioning.snapshot` directement depuis la base `conf_projet` partagée. Alternative écartée : recourir à `{{ target.schema }}` (schéma de build) — la table n'y est pas.

### 3. Simplification des requêtes de lecture
Les dimensionnels ne contenant plus qu'un snapshot, retirer les sous-requêtes `import_timestamp = (SELECT MAX(...))` dans :
- `modules/infra/database/repository/projet.py` : `get_list_contact`, `get_list_documentation`, `get_projet_location`, et `get` (suppression du `ORDER BY import_timestamp DESC LIMIT 1`).
- `modules/infra/database/repository/dataset_context.py` : `get_list`, `get`, `get_list_column_mapping`.

Les requêtes deviennent de simples `WHERE projet/ dataset = ...` sur les dimensionnels. `get_list_source_fichier` / `list_source_file_location` (déjà sans filtre temporel) et `get_projet_metadata` (lecture directe de `versioning.snapshot`) restent inchangées.

### 4. Mise à jour de `source_fichier`
Remplacer son CTE actuel `latest_import_timestamp` (max temporel seul) par `where d_loc.import_timestamp = {{ latest_completed_import_timestamp() }}`, en cohérence avec les dimensionnels.

## Risks / Trade-offs

- [Décalage de visibilité d'un run] → Le snapshot du run courant n'apparaît qu'au run suivant (car `dbt build` précède le flag `is_dag_completed`). Comportement voulu par l'utilisateur ; à **documenter** (README/DAG description) et valider avec les consommateurs, notamment `get_source_fichier`/lectures des dimensionnels.
- [Couplage au nom du projet de configuration] → La macro dépend du libellé fixe `Configuration des projets`, cohérent avec `nom_projet` de `dags.py`. Mitigation : défini en un seul endroit (la macro) ; à faire évoluer si le nom change.
- [Dépendance à `versioning.snapshot` dans dbt] → La macro suppose le schéma/table `versioning.snapshot` existant et peuplé au build. Il est créé par le flux `create_projet_snapshot`. En cas d'absence de snapshot terminé, les dimensionnels sortent vides (spécifié).

## Migration Plan

1. Ajouter la source `versioning/snapshot` dans `sources.yml` et la macro `latest_completed_import_timestamp()`.
2. Mettre à jour les 7 modèles pour filtrer sur le dernier snapshot terminé.
3. Simplifier les requêtes de lecture (`projet.py`, `dataset_context.py`).
4. Lancer `dbt build` (dans le DAG `configuration_projets`) puis valider les dimensionnels et les lectures.
5. **Rollback** : restaurer les fichiers SQL dbt et les requêtes sources, relancer le build. Sans impact structurel (pas de migration de schéma).

## Open Questions

Aucune bloquante. Le décalage de visibilité d'un run est acté par l'utilisateur ; si un comportement "snapshot courant immédiatement visible" était requis, il faudrait reconsidérer l'ordre dbt/flag dans `create_etl_dag`, hors périmètre de ce changement.
