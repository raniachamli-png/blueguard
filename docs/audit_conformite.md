# Matrice de conformité et preuves

Audit local effectué le **8 décembre 2026**. `PASS` signifie qu'une preuve
d'exécution ou un test correspondant a été observé. `PARTIAL` signifie que
l'implémentation existe, mais que l'exigence précise n'a pas encore été
démontrée en conditions réelles. Les identifiants de runs renvoient aux logs
Airflow sous `logs/dag_id=.../run_id=.../`.

| Exigence | Fichiers / DAG | Démonstration reproductible | Résultat observé | Statut |
|---|---|---|---|---|
| Batch processing | `dags/marsh_channel_pipeline.py`, `src/tasks/pipeline.py` | `.venv/bin/python -m scripts.airflow_command dags test marsh_channel_pipeline` | Run complet `manual__2026-12-08T11:21:24.287731+00:00` réussi; sources CSV/PSV/API/SQL, micro-batch, ETL, ELT, agrégation et contrôle qualité. 381 710 lignes validées; le contrôle qualité a passé. PSV et API sont simulés. | **PASS** |
| Streaming simulé par micro-batch | `src/streaming.py`, `dags/dag_streaming_demo.py` | `.venv/bin/python -m scripts.airflow_command dags test dag_streaming_demo` | Run `manual__audit_streaming_fixed_20261207T2342Z` réussi; 381 710 lignes en 77 lots; 381 710 inchangées à l'UPSERT. Simulation depuis le CSV, pas un broker temps réel. | **PASS** |
| Découplage CSV / fichier plat | `src/extract/flat_file_extractor.py`, `dags/dag_source_decoupling_demo.py`, `tests/test_flat_file.py` | `.venv/bin/python -m scripts.airflow_command dags test dag_source_decoupling_demo` | Deux branches indépendantes ont produit 381 710 lignes chacune; le fichier `.psv` est simulé et dérivé du CSV. Le contrat d'entrée est commun. | **PASS** |
| Contrats entre tâches | `src/contracts.py`, `src/tasks/pipeline.py`, `tests/test_csv_cleaner.py`, `tests/test_postgres_integration.py` | `.venv/bin/python -m unittest discover -s tests -q` | Les contrats contrôlent les 16 colonnes, largeur, types, site autorisé, timestamp avec fuseau et nombres finis; la validation du DAG batch a accepté 381 710 lignes. | **PASS** |
| Idempotence | `src/load/postgres.py`, `tests/test_postgres_integration.py` | `RUN_POSTGRES_TESTS=1 .venv/bin/python -m unittest discover -s tests -q` | Test PostgreSQL : premier UPSERT insère 1 ligne, le second la déclare inchangée, une modification ultérieure met à jour la ligne. En base après les démos : 381 710 lignes, 0 clé dupliquée. | **PASS** |
| Panne déterministe et reprise | `src/resilience.py`, `dags/dag_failure_recovery_demo.py`, `tests/test_resilience.py` | `.venv/bin/python -m scripts.airflow_command dags test dag_failure_recovery_demo --conf '{"fail_once": true}'` | Run `manual__audit_failure_20261207T2336Z` réussi après reprise à la tentative 2; 381 710 lignes source et cible, 0 clé dupliquée. | **PASS** |
| ETL | `src/transform/etl.py`, `dags/marsh_channel_pipeline.py` | `.venv/bin/python -m scripts.airflow_command dags test marsh_channel_pipeline` | Nettoyage/validation avant le chargement PostgreSQL; le load du run d'audit a traité 381 710 lignes, toutes inchangées lors de cette réexécution. | **PASS** |
| ELT | `src/transform/elt.py`, `sql/elt_transform.sql`, `dags/dag_elt_demo.py` | `.venv/bin/python -m scripts.airflow_command dags test dag_elt_demo --conf '{"partition_start":"2024-06-03T00:00:00+00:00","partition_end":"2024-06-04T00:00:00+00:00"}'` | Run Airflow du 8 décembre réussi; 381 710 lignes chargées en brut et 432 transformées dans PostgreSQL pour la partition du 3 juin. Le compteur a été corrigé pour compter les lignes sélectionnées, y compris si l'UPSERT ne modifie rien. | **PASS** |
| Ingestion via API | `src/api_server.py`, `src/api_client.py`, `dags/dag_api_ingestion_demo.py`, `tests/test_local_api.py` | `.venv/bin/python -m scripts.airflow_command dags test dag_api_ingestion_demo` | Run `manual__audit_api_20261207T2331Z` réussi; 381 710 mesures reçues en 382 pages. L'API est une simulation locale lisant le CSV. GET `/health` a répondu 200; la page 1 a 16 champs. | **PASS** |
| Ingestion SQL / PostgreSQL | `src/extract/sql_extractor.py`, `dags/dag_sql_ingestion_demo.py`, `tests/test_postgres_integration.py` | `.venv/bin/python -m scripts.airflow_command dags test dag_sql_ingestion_demo --conf '{"partition_start":"2024-06-03T00:00:00+00:00","partition_end":"2024-06-04T00:00:00+00:00"}'` | Run `manual__audit_sql_20261207T2326Z` réussi; 432 lignes extraites de `marsh_measurements_raw`, validées et chargées en staging. Watermark persisté. | **PASS** |
| UPSERT (INSERT/UPDATE) | `src/load/postgres.py`, `sql/create_tables.sql`, tests PostgreSQL | `RUN_POSTGRES_TESTS=1 .venv/bin/python -m unittest discover -s tests -q` | Assertions testées : insertion initiale, seconde exécution sans modification, puis mise à jour d'une valeur modifiée. Les clés métier sont uniques. | **PASS** |
| Logging | `src/logger.py`, `src/airflow_logging.py`, callbacks des DAGs | `.venv/bin/python -m unittest discover -s tests -p 'test_logger.py' -q` | Format observé : horodatage, niveau, `dag_id`, `task_id`, `run_id`, statut, message. Journal cumulatif : START 41, SUCCESS 45, ERROR 5, RETRY 3, TIMEOUT 1, BACKFILL 14. Les logs Airflow contiennent le détail de l'exception; `pipeline.log` n'ajoute que son type, jamais son message. | **PASS** |
| Background scheduling | `dags/dag_scheduled_quality_check.py` | `.venv/bin/python -m scripts.airflow_command dags list-runs dag_scheduled_quality_check --output json` | DAG non pausé, schedule `0 6 * * *` UTC. Runs planifiés `scheduled__2026-12-07T06:00:00+00:00` et `scheduled__2026-12-08T06:00:00+00:00` en succès. Le run du 8 décembre a démarré à 09:21:59 et fini à 09:23:00 UTC, après l'échéance 06:00; voir la réserve sur la ponctualité du scheduler. | **PASS** |
| Retry | `dags/dag_retry_timeout_demo.py`, `src/resilience.py` | `.venv/bin/python -m scripts.airflow_command dags test dag_retry_timeout_demo` | Run `manual__audit_retry_timeout_20261207T2345Z` réussi; tâche déterministe réussie à la tentative 3 après deux échecs et deux retries. | **PASS** |
| Timeout | `dags/dag_retry_timeout_demo.py`, callbacks de logging | `.venv/bin/python -m scripts.airflow_command dags test dag_retry_timeout_demo` | Dans le même run, la tâche `intentionally_slow` a été interrompue par son timeout de 3 s; le rapport `ALL_DONE` a terminé et le run global est en succès. | **PASS** |
| Backfill | `src/backfill.py`, `dags/dag_backfill_demo.py`, `tests/test_backfill.py` | `.venv/bin/python -m scripts.airflow_command backfill create --dag-id dag_backfill_demo --from-date 2021-06-30 --to-date 2021-06-30 --reprocess-behavior completed` | Run `backfill__2021-07-01T00:00:00+00:00` réussi; intervalle UTC du 30 juin, 167 lignes chargées, 167 inchangées à la reprise. Le DAG reste en pause par défaut. | **PASS** |

## Vérifications transversales

Commandes exécutées :

```bash
RUN_POSTGRES_TESTS=1 .venv/bin/python -m unittest discover -s tests -q
.venv/bin/python -m compileall -q src demos dags tests scripts
.venv/bin/python -m scripts.airflow_command dags list-import-errors
```

Résultats : **22 tests réussis**, compilation réussie, aucune erreur
d'importation de DAG. Les deux tables principales ont chacune 381 710 lignes
et 0 doublon sur `(datetime_utc, site)`. La démonstration de nettoyage a
conservé 381 710 lignes, rejeté 0 ligne et laissé inchangés les comptes de
valeurs manquantes. Aucun outlier n'est supprimé ni valeur imputée par le
nettoyeur.

Deux anciens runs Airflow de backfill sont toujours visibles en échec; ils
correspondent aux essais qui ont précédé les corrections de timetable et de
chemin de partition. Ils n'ont pas été effacés. Les deux enregistrements
correspondants de `pipeline_runs`, initialement restés à `RUNNING`, ont été
corrigés en `FAILED` avec leurs heures de fin issues des métadonnées Airflow.
