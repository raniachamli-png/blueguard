# Guide de démonstration — Soutenance

## Préparation

Dans le répertoire du projet, vérifier que les services Airflow et
`dataset-api` sont disponibles. Pour un démarrage à froid, le script démarre
PostgreSQL, le dag-processor, le scheduler, l'API server et l'API de dataset;
il peut demander `sudo` pour PostgreSQL :

```bash
bash scripts/start_airflow.sh
```

Ne pas démarrer une deuxième instance si les services fonctionnent déjà. Les
commandes Airflow passent par le wrapper du projet, jamais par le binaire
`airflow` directement :

```bash
.venv/bin/python -m scripts.airflow_command dags list-import-errors
.venv/bin/python -m scripts.airflow_command dags list --output json
```

Le premier a retourné aucune erreur à l'audit. Le DAG principal et le DAG
`dag_scheduled_quality_check` étaient non pausés; les DAGs de démo, dont le
backfill, étaient pausés.

## Ordre de présentation

### 1. Montrer les règles de preprocessing

```bash
.venv/bin/python -m demos.demo_clean_data
```

Résultat vérifié : 381 710 lignes lues et écrites, 0 rejet, mêmes comptes de
valeurs manquantes avant/après, 0 doublon exact. Le CSV brut est lu mais n'est
pas modifié.

### 2. Démontrer le batch principal

```bash
.venv/bin/python -m scripts.airflow_command dags test marsh_channel_pipeline
```

Dans les logs Airflow, montrer les tâches `extract`, `clean`, `validate`,
`load`. L'exécution d'audit a traité 381 710 lignes; après UPSERT, la cible
comptait toujours 381 710 lignes.

### 3. Montrer le découplage CSV / fichier plat

```bash
.venv/bin/python -m scripts.airflow_command dags test dag_source_decoupling_demo
```

Présenter les deux branches de staging et le résultat de comparaison
381 710 / 381 710. Préciser explicitement que le fichier `.psv` est simulé et
dérivé du CSV.

### 4. Montrer le streaming simulé

```bash
.venv/bin/python -m scripts.airflow_command dags test dag_streaming_demo
```

Résultat vérifié : 77 micro-lots pour 381 710 lignes. Expliquer qu'il s'agit
d'une simulation de micro-batch locale, pas d'un flux continu via broker.

### 5. Montrer l'ingestion SQL

```bash
.venv/bin/python -m scripts.airflow_command dags test dag_sql_ingestion_demo \
  --conf '{"partition_start":"2024-06-03T00:00:00+00:00","partition_end":"2024-06-04T00:00:00+00:00"}'
```

Résultat vérifié : 432 lignes de `marsh_measurements_raw` extraites, validées
et chargées en staging; le watermark est enregistré.

### 6. Montrer l'API locale paginée

```bash
curl --fail --silent --show-error http://127.0.0.1:8000/health
curl --fail --silent --show-error \
  'http://127.0.0.1:8000/measurements?page=1&page_size=2'
.venv/bin/python -m scripts.airflow_command dags test dag_api_ingestion_demo
```

L'API répond `status=ok`; son endpoint de mesures annonce 381 710 entrées.
L'exécution du DAG a reçu 382 pages et chargé les mesures dans PostgreSQL.
Préciser que cette API est une simulation locale fondée sur le CSV.

### 7. Comparer ETL et ELT

ETL, déjà montré par le DAG batch :

```bash
.venv/bin/python -m scripts.airflow_command dags test marsh_channel_pipeline
```

ELT sur la même source brute, limité à la journée du 3 juin pour la démo :

```bash
.venv/bin/python -m scripts.airflow_command dags test dag_elt_demo \
  --conf '{"partition_start":"2024-06-03T00:00:00+00:00","partition_end":"2024-06-04T00:00:00+00:00"}'
```

Preuve ELT : 381 710 lignes brutes chargées, 432 lignes de cette partition
transformées dans PostgreSQL. Ne pas comparer les durées : ce n'est pas un
benchmark et les volumes ETL/ELT du run sont différents.

### 8. Démontrer panne déterministe et reprise

```bash
.venv/bin/python -m scripts.airflow_command dags test dag_failure_recovery_demo \
  --conf '{"fail_once":true}'
```

Le flag déclenche une panne volontaire à la première tentative; le run audité
a repris à la tentative 2 et a fini avec 381 710 lignes, 0 clé dupliquée.

### 9. Démontrer retry et timeout

```bash
.venv/bin/python -m scripts.airflow_command dags test dag_retry_timeout_demo
```

Montrer que `fail_twice_then_succeed` réussit à la troisième tentative. La
tâche `intentionally_slow` échoue volontairement sur un timeout de 3 secondes;
`report_end_state` s'exécute avec `ALL_DONE`, donc le run global se termine en
succès. L'échec de cette tâche est attendu et n'est pas un échec du scénario.

### 10. Démontrer le backfill

Airflow 3.4 utilise `backfill create` (l'ancienne commande `dags backfill` a
été supprimée). Pour rejouer la journée déjà vérifiée :

```bash
.venv/bin/python -m scripts.airflow_command backfill create \
  --dag-id dag_backfill_demo \
  --from-date 2021-06-30 \
  --to-date 2021-06-30 \
  --reprocess-behavior completed
```

Le run observé `backfill__2021-07-01T00:00:00+00:00` a réussi sur l'intervalle
UTC du 30 juin et a chargé 167 lignes, toutes inchangées à l'UPSERT. Le DAG
reste en pause par défaut; cette commande explicite ne nécessite pas de le
laisser activé pour un rattrapage automatique.

### 11. Vérifier la planification

Le DAG `dag_scheduled_quality_check` est configuré et non pausé avec le cron
`0 6 * * *` UTC. Vérifier l'état et les runs :

```bash
.venv/bin/python -m scripts.airflow_command dags list --output json
.venv/bin/python -m scripts.airflow_command dags list-runs \
  dag_scheduled_quality_check --output json
```

Deux runs planifiés ont été observés en succès :
`scheduled__2026-12-07T06:00:00+00:00` et
`scheduled__2026-12-08T06:00:00+00:00`. Le 8 décembre, le scheduler a démarré
le run à 09:21:59 UTC et l'a terminé à 09:23:00 UTC, bien après son échéance de
06:00 UTC. La planification automatique est donc prouvée, mais il faut garder
le scheduler actif et surveiller ce retard avant de promettre une exécution
ponctuelle à 06:00.

## Contrôle final

```bash
RUN_POSTGRES_TESTS=1 .venv/bin/python -m unittest discover -s tests -q
.venv/bin/python -m compileall -q src demos dags tests scripts
.venv/bin/python -m scripts.airflow_command dags list-import-errors
```

La dernière validation a donné 22 tests réussis, une compilation réussie et
aucune erreur d'importation de DAG. Les preuves et statuts complets sont dans
[`audit_conformite.md`](audit_conformite.md).
