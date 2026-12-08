# Pipeline de suivi des marais

Projet local Airflow pour traiter le jeu de mesures du canal-marais fourni
dans le cadre du cours Ingénierie des Pipelines et DataOps (EST Tétouan).
L'environnement cible est Ubuntu/WSL, Python 3.14, Airflow 3.4.0,
`LocalExecutor` et PostgreSQL local. Le projet n'utilise pas Docker.

## État validé

Vérifications exécutées le 8 décembre 2026 sur Ubuntu/WSL, Python 3.14,
Airflow 3.4.0, `LocalExecutor` et PostgreSQL local :

- Suite complète, tests PostgreSQL opt-in inclus : **22 tests réussis** avec
  `RUN_POSTGRES_TESTS=1`.
- Compilation de `src`, `demos`, `dags`, `tests` et `scripts` réussie.
- `dags list-import-errors` ne retourne aucune erreur.
- `marsh_measurements_raw` et `marsh_measurements` contiennent chacun
  **381 710 lignes**, sans doublon sur la clé `(datetime_utc, site)`.
- Démo de nettoyage : 381 710 lignes lues et écrites, 0 rejet; les nombres de
  valeurs manquantes avant/après sont identiques et 0 doublon exact est observé.
- Le DAG batch, les démos de découplage, streaming, reprise, SQL, API, ELT,
  retry/timeout et le backfill partitionné ont des preuves d'exécution. Les
  mesures détaillées, identifiants de runs et commandes sont dans
  [`docs/audit_conformite.md`](docs/audit_conformite.md).
- Le DAG de qualité planifié est activé avec un schedule `0 6 * * *` UTC.
  Deux exécutions automatiques ont réussi les 7 et 8 décembre 2026; le détail
  et le retard de démarrage observé sont consignés dans
  [`docs/audit_conformite.md`](docs/audit_conformite.md).
- Le DAG principal `marsh_channel_pipeline` réunit maintenant les flux métier :
  CSV, PSV simulé, API locale, SQL, micro-batch, ETL, ELT, agrégation et contrôle
  qualité. Le run complet `manual__2026-12-08T11:21:24.287731+00:00` a réussi :
  **381 710 lignes**, 382 pages API, 77 micro-lots, 381 710 lignes extraites par
  SQL et ELT, contrôle qualité réussi. Les DAGs de démonstration
  failure/retry/timeout/backfill/scheduling restent séparés.

Les anciennes exécutions de backfill en échec sont conservées dans Airflow.
Leurs deux lignes de suivi PostgreSQL ont été remises à l'état `FAILED` à partir
des états Airflow vérifiés. Le run de backfill corrigé du 30 juin 2021 est en
succès et a traité 167 lignes. Aucun run ni fichier brut n'a été supprimé.

## Historique du travail

Le projet a été construit en plusieurs étapes, depuis l'installation locale
jusqu'à la validation finale :

1. Mise en place d'un environnement Python 3.14 dédié dans `.venv/`, avec
   PostgreSQL local, Airflow 3.4.0 et `LocalExecutor`; aucun Docker n'est utilisé.
2. Séparation des deux bases PostgreSQL locales :
   `airflow_db` pour les métadonnées internes d'Airflow et `marsh` pour les
   données métier du pipeline.
3. Création du projet en modules (`src/`) et des scripts d'installation,
   d'initialisation, de démarrage et d'arrêt.
4. Ajout de l'extraction CSV, du nettoyage, des contrats de colonnes et des
   démonstrations de staging. Le nettoyage conserve les valeurs manquantes,
   n'impute rien et ne supprime aucun outlier.
5. Création des tables métier dans le schéma PostgreSQL `public`, puis chargement
   initial du CSV réel dans `marsh_measurements_raw`.
6. Ajout du chargement cible avec `INSERT ON CONFLICT`/UPSERT sur la clé
   `(datetime_utc, site)`, des transformations ETL/ELT et de l'agrégation
   quotidienne.
7. Implémentation des démos batch, micro-batch simulé, découplage des sources,
   ingestion API locale, ingestion SQL, panne/reprise, retry, timeout, scheduling
   et backfill.
8. Ajout du journal applicatif `logs/pipeline.log`, des callbacks Airflow et du
   suivi des runs dans `pipeline_runs`.
9. Ajout des tests unitaires et des tests PostgreSQL opt-in. Les tables temporaires
   sont utilisées pour les tests d'intégration afin de ne pas modifier les tables
   métier réelles.
10. Exécution des audits, correction des problèmes rencontrés, conservation
    explicite des anciens runs échoués et vérification finale des volumes,
    de l'idempotence et des imports de DAG.
11. Réunion des sources métier dans `marsh_channel_pipeline`, puis exécution
    complète confirmant les volumes et le contrôle qualité.

Les principaux documents détaillés sont le
[compte rendu](docs/compte_rendu.md), la
[matrice de conformité](docs/audit_conformite.md) et le
[guide de soutenance](docs/guide_soutenance.md).

## Base de données

Le projet utilise deux bases PostgreSQL locales définies dans `.env` :

| Base | Rôle / utilisateur | Utilisation |
|---|---|---|
| `marsh` | `marsh_user` | Données métier du pipeline : mesures brutes, mesures structurées, agrégats et suivi des exécutions. |
| `airflow_db` | `airflow_user` | Métadonnées d'Airflow : DAG, runs, tâches, pools, connexions, journaux et migrations internes. |

Dans `marsh`, les objets métier sont créés dans le schéma PostgreSQL
par défaut `public` par [`sql/create_tables.sql`](sql/create_tables.sql).
Les scripts ne créent pas de schéma métier supplémentaire. Le chargement initial
est effectué par [`scripts/initialize_project_db.py`](scripts/initialize_project_db.py),
qui vérifie PostgreSQL avec `SELECT 1`, crée les tables avec `IF NOT EXISTS`,
puis charge le CSV réel dans `marsh_measurements_raw`.

### `marsh_measurements_raw`

Zone brute conservant les valeurs telles que reçues du CSV :

| Colonne | Type PostgreSQL | Description |
|---|---|---|
| `datetime_utc` | `TEXT NOT NULL` | Horodatage source, clé métier avec `site`. |
| `site` | `TEXT NOT NULL` | Site de mesure, clé métier avec `datetime_utc`. |
| `lat`, `lon` | `TEXT NOT NULL` | Latitude et longitude conservées sous forme texte à l'entrée. |
| `depth`, `salinity`, `temperature`, `doconc`, `dosat`, `ph`, `chla`, `turbidity`, `tair`, `rhumid`, `patm`, `wspd` | `TEXT` | Mesures source; les valeurs vides restent comme `NULL`. |
| `source_file` | `TEXT NOT NULL` | Nom du fichier source chargé. |
| `loaded_at` | `TIMESTAMPTZ NOT NULL` | Date de chargement, valeur par défaut `now()`. |

Clé primaire : `(datetime_utc, site)`.

### `marsh_measurements`

Table cible structurée contenant les valeurs converties :

| Colonne | Type PostgreSQL | Description |
|---|---|---|
| `datetime_utc` | `TIMESTAMPTZ NOT NULL` | Horodatage converti avec fuseau horaire. |
| `site` | `TEXT NOT NULL` | Site de mesure. |
| `lat`, `lon` | `NUMERIC NOT NULL` | Coordonnées numériques. |
| `depth`, `salinity`, `temperature`, `doconc`, `dosat`, `ph`, `chla`, `turbidity`, `tair`, `rhumid`, `patm`, `wspd` | `NUMERIC` | Mesures numériques optionnelles. |
| `updated_at` | `TIMESTAMPTZ NOT NULL` | Dernière mise à jour par UPSERT, valeur par défaut `now()`. |

Clé primaire : `(datetime_utc, site)`. La clé constitue l'identifiant métier
évitant les doublons.

### `marsh_daily_counts`

Agrégat dérivé, calculé par jour UTC et par site :

| Colonne | Type PostgreSQL | Description |
|---|---|---|
| `day_utc` | `DATE NOT NULL` | Jour calculé à partir de `datetime_utc` en UTC. |
| `site` | `TEXT NOT NULL` | Site concerné. |
| `observation_count` | `BIGINT NOT NULL` | Nombre d'observations. |
| `updated_at` | `TIMESTAMPTZ NOT NULL` | Dernière mise à jour, valeur par défaut `now()`. |

Clé primaire : `(day_utc, site)`.

### `pipeline_state`

Watermark et état JSON incrémental par pipeline :

| Colonne | Type PostgreSQL | Description |
|---|---|---|
| `pipeline_name` | `TEXT PRIMARY KEY` | Identifiant du pipeline. |
| `watermark` | `TIMESTAMPTZ NOT NULL` | Dernière borne temporelle traitée. |
| `state` | `JSONB NOT NULL` | États supplémentaires du pipeline, valeur par défaut `{}`. |
| `updated_at` | `TIMESTAMPTZ NOT NULL` | Dernière mise à jour, valeur par défaut `now()`. |

### `pipeline_runs`

Suivi des exécutions du pipeline :

| Colonne | Type PostgreSQL | Description |
|---|---|---|
| `run_id` | `TEXT PRIMARY KEY` | Identifiant du run Airflow ou du test. |
| `dag_id` | `TEXT NOT NULL` | Identifiant du DAG concerné. |
| `started_at` | `TIMESTAMPTZ NOT NULL` | Début de l'exécution. |
| `ended_at` | `TIMESTAMPTZ` | Fin de l'exécution. |
| `status` | `TEXT NOT NULL` | `RUNNING`, `SUCCESS`, `FAILED` ou `PARTIAL`. |
| `rows_processed` | `BIGINT NOT NULL` | Nombre de lignes traitées, zéro par défaut. |

Les transformations utilisent les fichiers SQL [`sql/elt_transform.sql`](sql/elt_transform.sql)
et [`sql/upsert.sql`](sql/upsert.sql). L'UPSERT conserve une ligne inchangée
sans modifier `updated_at` et met à jour la ligne uniquement lorsqu'une valeur
diffère. Aucun outlier n'est supprimé et aucune valeur numérique n'est imputée
par le pipeline.

## Sources et données

- CSV brut : `data/raw/971943_v1_marsh_channel_monitoring.csv`
- Zones de travail : `data/staging/extracted/`,
  `data/staging/cleaned/` et `data/staging/rejected/`
- Un fichier plat original n'a pas été fourni avec les entrées du cours.
  `data/simulated/971943_v1_marsh_channel_monitoring.simulated.psv` est une
  source pipe-delimited simulée, dérivée du CSV et marquée comme telle; elle ne
  doit pas être présentée comme un fichier original.

Le nettoyage conserve les valeurs manquantes, n'impute aucune valeur et ne
supprime aucun outlier. Les lignes invalides sont destinées à
`data/staging/rejected/`; le fichier brut reste inchangé.

## Architecture

- `src/` : contrats, extraction CSV/fichier plat/SQL/API, nettoyage,
  transformations ETL et ELT, chargement PostgreSQL et journalisation.
- `dags/` : DAG principal et démonstrations de streaming simulé, découplage,
  reprise, API, SQL, ELT, scheduling, retry/timeout et backfill.
- `marsh_channel_pipeline` affiche les 23 tâches du flux métier complet :
  branches CSV/PSV/API/SQL, ETL, micro-batch, ELT, agrégation quotidienne et
  contrôle qualité.
- `demos/` : démonstrations lançables avec `python -m demos.<nom>`.
- `tests/` : tests unitaires et tests d'intégration PostgreSQL opt-in.
- `scripts/` : installation, provisionnement, initialisation, démarrage et
  arrêt des services.
- `logs/` : journaux Airflow et journal applicatif `pipeline.log`.

Le streaming est une simulation par micro-batch à partir du CSV; Airflow n'est
pas utilisé comme moteur de streaming natif. Le fichier plat est simulé à
partir du CSV et reste étiqueté comme tel. Le DAG `dag_backfill_demo` est en
pause à sa création afin d'éviter un backfill historique non voulu. Le DAG
`dag_scheduled_quality_check` est activé; consulter
[`docs/guide_soutenance.md`](docs/guide_soutenance.md) pour le protocole de
démonstration et la preuve d'exécution automatique.

## Pipeline métier complet

Le DAG `marsh_channel_pipeline` rassemble les traitements qui manipulent les
données métier dans un même run. Les tâches sont reliées dans cet ordre général :

1. **CSV principal** : `extract_csv` → `clean_csv_stage` →
   `validate_csv_stage` → `load_raw` → `load_etl`.
2. **Fichier plat simulé** : `extract_flat` → `clean_flat` → `validate_flat` →
   `compare_flat`. Cette branche vérifie que le PSV dérivé du CSV respecte le
   même contrat et contient le même nombre de lignes; elle ne prétend pas être
   une source originale indépendante.
3. **Micro-batch** : `stream_data` découpe le CSV en lots de 5 000 lignes et les
   charge avec UPSERT. C'est une simulation, pas du streaming continu.
4. **API locale** : `extract_api` → `clean_api` → `validate_api` → `load_api`.
   L'API lit le CSV local par pages; elle n'est pas une API externe réelle.
5. **Ingestion SQL** : `get_sql_bounds` → `extract_sql` → `clean_sql` →
   `validate_sql` → `load_sql` → `commit_watermark`. L'extraction lit la table
   brute PostgreSQL entre les bornes temporelles des mesures.
6. **ELT** : `transform_elt` charge la source brute puis exécute la transformation
   SQL dans PostgreSQL sur l'intervalle de données.
7. **Finalisation** : `aggregate_daily` met à jour les comptages par jour et site,
   puis `quality_check` vérifie les volumes des sources, de la cible et des
   agrégats.

Les étapes qui écrivent dans `marsh_measurements` sont ordonnées pour éviter
qu'elles se concurrencent. Les chargements utilisent la clé `(datetime_utc,
site)` et sont idempotents. Les 23 identifiants de tâches sont :
`extract_csv`, `clean_csv_stage`, `validate_csv_stage`, `load_raw`, `load_etl`,
`extract_flat`, `clean_flat`, `validate_flat`, `compare_flat`, `stream_data`,
`extract_api`, `clean_api`, `validate_api`, `load_api`, `get_sql_bounds`,
`extract_sql`, `clean_sql`, `validate_sql`, `load_sql`, `commit_watermark`,
`transform_elt`, `aggregate_daily` et `quality_check`.

### Résultat du run complet validé

Le run Airflow `manual__2026-12-08T11:21:24.287731+00:00` s'est terminé en succès.
Le CSV, le PSV simulé, l'API, le micro-batch, le SQL et l'ELT ont chacun traité
**381 710 lignes**; l'API a répondu en **382 pages** et le micro-batch en
**77 lots**. Le contrôle final a observé 381 710 mesures chargées et 381 710
observations agrégées. Le résultat est consultable dans l'interface Airflow
sur `marsh_channel_pipeline`, onglets **Grid** ou **Graph**, puis les logs de
la tâche `quality_check`.

Les démonstrations de reprise après panne, retry, timeout, scheduling et
backfill sont volontairement des DAGs séparés : certaines provoquent des
échecs contrôlés ou utilisent leurs propres paramètres. La liste comprend
notamment `dag_failure_recovery_demo`, `dag_retry_timeout_demo`,
`dag_scheduled_quality_check` et `dag_backfill_demo`.

## Installation et lancement

Prérequis : Ubuntu/WSL, Python 3.14, PostgreSQL local et le venv du projet dans
`.venv/`. Ne pas utiliser la commande `airflow` directement : elle peut
sélectionner une configuration différente, notamment SQLite.

```bash
bash scripts/setup.sh
bash scripts/start_airflow.sh
```

Le setup nécessite des privilèges système pour démarrer PostgreSQL et créer les
rôles ou bases déclarés mais absents. Examiner le script avant utilisation.
Pour exécuter des commandes Airflow, utiliser le wrapper du projet :

```bash
.venv/bin/python -m scripts.airflow_command dags list
```

Pour arrêter les processus lancés par le projet :

```bash
bash scripts/stop_airflow.sh
```

### Consulter les résultats dans Airflow

Ouvrir **http://localhost:8080**, puis aller dans **DAGs →
`marsh_channel_pipeline` → Runs**. Choisir le run terminé en succès, puis
**Grid** ou **Graph**; cliquer sur une tâche et ouvrir **Logs** ou **XCom**.
Le port `8000` sert à l'API locale de données, pas à l'interface Airflow.
Se connecter avec `AIRFLOW_ADMIN_USERNAME` et `AIRFLOW_ADMIN_PASSWORD` définis
dans `.env`. Pour lancer un nouveau run, choisir le DAG et cliquer **Trigger**;
aucune configuration JSON n'est requise pour le pipeline principal. Le run
complet a pris environ 11 minutes lors de la validation. Le script
`start_airflow.sh` démarre Airflow et l'API locale nécessaires.

Le run peut aussi être lancé depuis le terminal :

```bash
.venv/bin/python -m scripts.airflow_command dags test marsh_channel_pipeline
```

## Démonstrations

Nettoyage du CSV :

```bash
.venv/bin/python -m demos.demo_clean_data
```

Autres démos disponibles :

```bash
.venv/bin/python -m demos.demo_source_decoupling
.venv/bin/python -m demos.demo_streaming
```

Les démos qui chargent PostgreSQL nécessitent la configuration locale. Les DAGs
de démonstration se déclenchent depuis Airflow et peuvent exiger une
configuration de run; consulter leur code avant de les lancer. En particulier,
ne pas activer `dag_backfill_demo` sans vérifier les dates et le volume de
backfill attendus.

## Tests

Les commandes de vérification du dépôt sont :

```bash
RUN_POSTGRES_TESTS=1 .venv/bin/python -m unittest discover -s tests -q
.venv/bin/python -m compileall -q src demos dags tests scripts
.venv/bin/python -m scripts.airflow_command dags list-import-errors
```

Les tests PostgreSQL créent des tables temporaires; ils sont désactivés sans
`RUN_POSTGRES_TESTS=1`. Après l'ajout des tâches d'agrégation et de contrôle
qualité au DAG principal, la suite complète compte **22 tests réussis** et
`tasks list marsh_channel_pipeline` affiche les 23 tâches du flux. Le run complet
a aussi été exécuté avec succès; sa durée observée était d'environ 11 minutes
avec le jeu de 381 710 lignes.

## Suite du projet

- Remplacer le PSV simulé par un véritable fichier plat indépendant si le
  fichier source original est fourni; aucun fichier plat original n'a été
  trouvé dans les entrées vérifiées.
- Ajouter les notions futures en suivant la procédure d'évolution de
  [`docs/compte_rendu.md`](docs/compte_rendu.md).
- Consulter la matrice finale et le guide de soutenance :
  [`docs/audit_conformite.md`](docs/audit_conformite.md) et
  [`docs/guide_soutenance.md`](docs/guide_soutenance.md).
