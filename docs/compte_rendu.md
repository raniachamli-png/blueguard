# Compte rendu — Pipeline de suivi des marais

## Scénario

Le projet traite le jeu local de mesures du canal-marais fourni pour le cours
Ingénierie des Pipelines et DataOps (EST Tétouan). Le CSV source contient
381 710 enregistrements et 16 colonnes de mesure. Le but est de valider,
préparer, charger et agréger les observations avec Airflow et PostgreSQL local.
Le projet cible Ubuntu/WSL, Python 3.14, Airflow 3.4.0 et `LocalExecutor`, sans
Docker.

## Architecture

```mermaid
flowchart LR
    CSV["CSV brut"] --> STAGE["Staging / contrat"]
    FLAT["PSV simulé, dérivé du CSV"] --> STAGE
    API["dataset-api locale, simulation"] --> APISTAGE["Staging API"]
    SQL["PostgreSQL : marsh_measurements_raw"] --> SQLSTAGE["Staging SQL"]
    STAGE --> ETL["Airflow ETL : nettoyer puis charger"]
    APISTAGE --> ETL
    SQLSTAGE --> ETL
    CSV --> RAW["PostgreSQL : marsh_measurements_raw"]
    RAW --> ELT["Airflow ELT : transformer dans PostgreSQL"]
    ETL --> TARGET["PostgreSQL : marsh_measurements"]
    ELT --> TARGET
    TARGET --> APIRESULT["dataset-api : lecture paginée du CSV simulé"]
```

Le flux d'API est un service local de démonstration et lit le CSV; il n'expose
pas le résultat PostgreSQL. Le fichier plat n'est pas un original fourni par le
professeur : `data/simulated/971943_v1_marsh_channel_monitoring.simulated.psv`
est dérivé du CSV et identifié comme simulé.

## Résultats par exigence

### 1. Batch processing

`marsh_channel_pipeline` réunit les sources CSV, PSV simulé, API locale et SQL,
ainsi que les traitements micro-batch, ETL, ELT, agrégation et contrôle qualité.
Le run complet `manual__2026-12-08T11:21:24.287731+00:00` a réussi. Chaque source
complète a fourni 381 710 lignes; l'extraction SQL initiale a lu 381 710 lignes,
l'ELT en a transformé 381 710 et le contrôle qualité a passé. Le PSV et l'API
restent explicitement des simulations. Les démos de panne, retry, timeout,
scheduling et backfill restent des DAGs indépendants.

Le run antérieur `manual__audit_20261207T2320Z` avait validé le flux batch
simple. Le run complet répété a conservé les lignes métier existantes grâce à
l'UPSERT idempotent.

### 2. Streaming simulé

`src/streaming.py` lit le CSV en micro-lots; ce n'est pas un moteur de streaming
continu ni un broker. Le run `manual__audit_streaming_fixed_20261207T2342Z` a
traité 381 710 lignes en 77 lots.

### 3. Découplage des sources

`dag_source_decoupling_demo` contient une branche CSV et une branche PSV
indépendantes vers le staging. La comparaison a observé 381 710 lignes dans
chaque branche. Le PSV est simulé à partir du CSV; il n'est pas présenté comme
une donnée originale du cours.

### 4. Contrats entre tâches

`src/contracts.py` définit les 16 colonnes attendues et valide la largeur,
l'horodatage avec fuseau, les valeurs numériques finies et les sites autorisés.
Les tâches échangent chemins et nombres de lignes via XCom. Les tests de contrat
et la tâche de validation du run batch ont réussi.

### 5. Idempotence

L'UPSERT identifie une mesure par `(datetime_utc, site)`. Les tests PostgreSQL
temporaires vérifient insertion, répétition inchangée et mise à jour d'une
valeur modifiée. Après les démos, les tables raw et cible contiennent chacune
381 710 lignes avec 0 clé dupliquée.

### 6. Panne et reprise

`dag_failure_recovery_demo` prend le booléen `fail_once`; la panne n'est pas
aléatoire. Le run d'audit a repris à la deuxième tentative et a terminé avec
381 710 lignes, 0 doublon métier. Un callback de DAG marque désormais les runs
de backfill échoués `FAILED` dans `pipeline_runs`; le test PostgreSQL vérifie
qu'un run échoué reçoit un état terminal et une heure de fin.

### 7. ETL

Dans le chemin ETL, les valeurs sont nettoyées et validées avant l'écriture
dans la table structurée. Le run batch principal a parcouru les 381 710
enregistrements.

### 8. ELT

`dag_elt_demo` charge d'abord le CSV dans la table brute, puis exécute
`sql/elt_transform.sql` dans PostgreSQL. Le run corrigé du 8 décembre a chargé
381 710 lignes brutes et sélectionné 432 mesures pour la partition du
3 juin 2024. Le compteur reporte le nombre sélectionné, pas seulement le nombre
de lignes insérées/modifiées; les UPSERTs inchangés sont donc comptés.

**Comparaison.** ETL transforme avant le chargement structuré; il rend les
règles visibles et validables dans le code Python, mais implique une étape de
staging. ELT charge d'abord les valeurs brutes, puis utilise PostgreSQL pour
transformer une partition; il réutilise le moteur SQL, mais dépend des types et
des règles portés par le schéma et la requête SQL. Les volumes démontrés
diffèrent car le chemin ELT a été limité à une journée; aucune comparaison de
performance chiffrée n'est revendiquée.

### 9. Ingestion via API

`dataset-api` expose une simulation paginée basée sur le CSV local. Le DAG API
a reçu 381 710 mesures en 382 pages, et le chargement PostgreSQL s'est terminé
sans doublon. Le service n'est pas présenté comme une API externe réelle.

### 10. Ingestion SQL

`dag_sql_ingestion_demo` lit `marsh_measurements_raw` par intervalle UTC,
écrit un fichier de staging et persiste le watermark. Le run du 3 juin a extrait
432 lignes et validé 432 lignes sans rejet.

### 11. UPSERT

Les tests PostgreSQL opt-in prouvent insertion, absence de modification sur
répétition et mise à jour d'une mesure modifiée. Les runs réels ont aussi
chargé des lignes inchangées sans gonfler les tables.

### 12. Logging

`src/logger.py` écrit sous `logs/pipeline.log` avec horodatage, niveau,
`dag_id`, `task_id`, `run_id`, statut et message. Les callbacks couvrent start,
succès, erreur, retry, timeout et backfill. Au relevé, le fichier cumulait
START 41, SUCCESS 45, ERROR 5, RETRY 3, TIMEOUT 1 et BACKFILL 14. Les détails
d'exception restent dans les logs Airflow; le journal applicatif ne copie pas
le message d'exception pour éviter d'y propager des données sensibles.

### 13. Background scheduling

`dag_scheduled_quality_check` est non pausé avec le cron `0 6 * * *` en UTC.
Au relevé, Airflow annonçait le 9 décembre 2026 à 06:00 UTC comme prochaine
échéance. Une exécution automatique n'a pas été observée pendant la validation :
ce point reste partiel.

### 14. Retry

Dans `dag_retry_timeout_demo`, la tâche échoue volontairement deux fois et
réussit à la troisième tentative. Les logs Airflow du run d'audit montrent le
succès à la tentative 3 et les événements de retry.

### 15. Timeout

La tâche `intentionally_slow` dort 8 secondes avec un timeout de 3 secondes.
L'échec par timeout est attendu; `report_end_state` utilise `ALL_DONE`, ce qui
laisse le run global se terminer avec succès et rend l'état observable.

### 16. Backfill

`dag_backfill_demo` utilise des intervalles quotidiens UTC et reste en pause à
sa création. Le backfill du 30 juin 2021 a terminé avec succès, extrait,
nettoyé et chargé 167 lignes, puis les a retrouvées inchangées à la répétition.
Deux anciens runs en échec, antérieurs aux corrections, restent visibles dans
l'historique Airflow.

## Preprocessing observé

Commande exécutée :

```bash
.venv/bin/python -m demos.demo_clean_data
```

Résultat : 381 710 lignes lues, 381 710 écrites, 0 rejet, 0 doublon exact avant
et après. Les nombres de valeurs manquantes par colonne sont identiques avant
et après (notamment `depth` 5 844, `salinity` 15 267, `temperature` 5 751,
`doconc` et `dosat` 72 745 chacun, `ph` 48 160, `chla` 82 288 et `turbidity`
266 398). Aucune imputation ni suppression d'outlier n'est effectuée.

## Validation et limites

Le 8 décembre 2026, `RUN_POSTGRES_TESTS=1 .venv/bin/python -m unittest
discover -s tests -q` a exécuté **22 tests avec succès**. La compilation
complète a réussi et `dags list-import-errors` n'a retourné aucune entrée.
Les résultats détaillés et les commandes se trouvent dans
[`audit_conformite.md`](audit_conformite.md); la séquence de présentation est
dans [`guide_soutenance.md`](guide_soutenance.md).

Limites constatées : fichier plat et API sont simulés; le streaming est
micro-batch; le scheduling automatique attend sa première preuve par
exécution; la comparaison ETL/ELT n'est pas un benchmark. Les anciens runs
Airflow échoués sont conservés comme historique.

## Évolution

Pour ajouter une notion du cours :

1. Ajouter le traitement réutilisable dans un module `src/<module>/`.
2. Créer un DAG ou une démo séparée, avec contrats explicites pour ses entrées
   et sorties.
3. Ajouter un test focalisé dans `tests/`; si PostgreSQL est requis, utiliser
   les tables temporaires du test d'intégration opt-in.
4. Journaliser les événements avec `src/logger.py` et réutiliser les callbacks
   `src/airflow_logging.py` pour les tâches Airflow.
5. Ajouter commande, résultat mesuré et statut à `docs/audit_conformite.md`,
   puis intégrer l'étape à `docs/guide_soutenance.md` et au README.
6. Valider avec la suite de tests, `compileall` et `dags list-import-errors`.

Une notion ne passe à `PASS` qu'après une preuve de test ou d'exécution réelle;
les simulations et limites doivent être explicitement indiquées.
