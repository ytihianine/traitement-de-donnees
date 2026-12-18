# Tasks

## 1. Package DAG dédié S3

- [x] 1.1 Créer `dags/applications/s3_archivage/config.py` exposant `dag_id_s3_archivage` et `nom_projet_s3_archivage`, et vérifier que le module s'importe (`env/bin/python -c "from dags.applications.s3_archivage import config"`).
- [x] 1.2 Créer `dags/applications/s3_archivage/tasks.py` avec l'étape `trigger_s3_archivage()` qui retourne un `TriggerDagRunOperator` pointant vers `dag_id_s3_archivage`, avec `conf={"nom_projet": <projet du contexte>}` et `wait_for_completion=True`, et vérifier que les paramètres conf/l'attente sont présents via un test unitaire sur la fonction (constructeur appelé avec les bons arg/conf).
- [x] 1.3 Créer `dags/applications/s3_archivage/dags.py` déclarant `create_dag(DagDefinition(...), steps=[validate_dag_parameters, copy_s3_files, del_s3_files])` avec `nom_projet` déclaré comme `Param` configurable (remplaçable par le `conf`), et vérifier que le DAG se construit dans le DagBag (`env/bin/dagbag` ou test d'import).
- [x] 1.4 Créer `dags/applications/s3_archivage/README.md` selon le modèle `docs/configuration_projet.md` (en français), et vérifier le fichier.

## 2. Intégration factory

- [x] 2.1 Dans `create_etl_dag` (`modules/infra/airflow/dag_factory.py`), retirer `copy_s3_files`/`del_s3_files` de la chaîne et les remplacer par `trigger_s3_archivage`, en conservant l'ordre (archivage après `update_projet_snapshot_status`, avant `delete_tmp_tables`), et vérifier que les tests existants de la factory passent.
- [x] 2.2 Ajouter au paramètre optionnel de `create_etl_dag` `with_s3_archivage: bool = True` ; à `False`, ne pas insérer l'étape de déclenchement, et vérifier par un test unitaire que la liste des étages diffère selon `True`/`False`.
- [x] 2.3 Vérifier la résolution du projet à l'exécution : confirmer sur un run de test (`dags/dag_verification`) que `copy_s3_files` reçoit bien le `nom_projet` transmis par le `conf` du DAG dédié (pas la valeur statique), et corriger la déclaration `Param`/mécanisme si l'écart Airflow est confirmé.

## 3. Tests et documentation

- [x] 3.1 Ajouter un test dans `modules/infra/airflow/common_tasks/tests/` couvrant l'ordonnancement archivage→nettoyage du package S3 (`copy_s3_files` avant `del_s3_files`), et vérifier qu'il passe via `env/bin/pytest`.
- [x] 3.2 Mettre à jour `modules/infra/airflow/dag_factory.py` docstring et `docs/dags.md` pour décrire le DAG dédié S3 et le déclenchement par la factory (en français), et vérifier la cohérence du texte avec la chaîne réelle.

## 4. Intégration et validation

- [x] 4.1 Lancer `openspec validate --change "dedicate-s3-actions-dag"` et corriger tout écart puis valider.
- [x] 4.2 Charger le DagBag complet et vérifier que tous les DAG ETL existants se construisent toujours avec la nouvelle chaîne (`env/bin/python -c "import glob, importlib; [importlib.import_module(p[:-3].replace('/', '.')) for p in glob.glob('dags/*/*/dags.py')]"` ou commande équivalente) et que `s3_archivage` apparaît.
- [x] 4.3 Lancer `make run-pre-commit` (ou `pre-commit run --all-files`) et vérifier qu'il passe (black, ruff, hooks).

## Workflow follow-up

- Archivez le change `dedicate-s3-actions-dag` après relecture et validation des specs.
- Vérifiez le résultat archivé.
