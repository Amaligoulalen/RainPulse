# RainPulse

**Satellite-Based Precipitation Monitoring and Prediction over Morocco Using Distributed Big Data Analytics**

## Démonstration de RainPulse

Ce pilote individuel d’Amal Igoulalen utilise un historique NASA IMERG Final sur Casablanca-Settat. Le lot lit des archives. Kafka Connect rejoue des observations vers Kafka. Spark traite les deux voies, puis Delta Lake et Great Expectations permettent de conserver, contrôler et réconcilier les données. Spark SQL et MLlib produisent le cube et les prédictions. Airflow ordonne le workflow et MLflow trace les expériences. PostgreSQL et Superset restituent les résultats, tandis que Prometheus et Grafana suivent les services.

[Guide oral en français](docs/RainPulse%20-%20Guide%20de%20soutenance%20-%20Amal%20Igoulalen.docx) · [Diaporama PowerPoint](docs/RainPulse%20-%20Soutenance%20-%20Amal%20Igoulalen.pptx) · [Rapport technique](RainPulse%20-%20Rapport%20technique%20-%20Amal%20Igoulalen.pdf)

### Superset

![Capture Superset avec les moyennes quotidiennes, les cellules, les cumuls et la région](docs/screenshots/superset.jpg)

Les pics de la courbe situent les journées humides. Les centres de grille localisent ces mesures. Les cumuls sont affichés seulement lorsque la période est complète.

![Capture Superset avec anomalies, jours secs et observations face aux prédictions](docs/screenshots/superset-analyse.jpg)

Les écarts saisonniers et les séquences sèches complètent la lecture des pluies moyennes.

![Capture Superset avec fortes pluies, prévisions et erreurs des modèles](docs/screenshots/superset-modeles.jpg)

Le tableau des fortes pluies localise les jours-cellules au-dessus du seuil. Les deux courbes et les scores montrent les limites de la prédiction.

| Panneau | Lecture et intérêt |
| --- | --- |
| Pluie moyenne par jour | Moyenne du cumul journalier en mm sur les cellules sélectionnées. Un pic situe une journée humide et aide à choisir une date à examiner. |
| Pluie moyenne par centre de grille | Une ligne par latitude et longitude. La moyenne sur les jours sélectionnés permet de comparer les lieux. |
| Cumuls mensuels et annuels | Moyenne des cumuls de période par cellule et nombre de jours observés. Une valeur vide signale une couverture incomplète, comme en avril. |
| Comparaison régionale | Moyenne journalière par région en mm. Un seul territoire apparaît dans le pilote, Casablanca-Settat. |
| Écart à la moyenne saisonnière | Écart en mm par rapport à une référence de l’historique antérieur. Positif signifie plus humide. Cette référence courte sert à situer un épisode. |
| Séquence sèche maximale | Maximum quotidien du compteur de jours secs parmi les cellules. La hausse signale la persistance d’une séquence. Le seuil analytique est de 1 mm. |
| Fortes pluies | Une ligne par cellule et par date à partir de 20 mm. Les 18 lignes recensées permettent de localiser les épisodes. Plusieurs lignes peuvent partager une date. |
| Observations et prédictions | Deux moyennes journalières en mm. Montrer les pics observés et les écarts du modèle. Les prévisions apparaissent aux dates où le modèle a été évalué. |
| Erreurs de validation et de test | Comparer les candidats sur des périodes distinctes. La validation sert au choix. Le test mesure la performance sur des dates réservées. |

### Grafana

![Capture Grafana avec les volumes Bronze, Silver, quarantaine et les états d’exécution](docs/screenshots/grafana.jpg)

Les volumes décrivent le pipeline. Les indicateurs d’échec indiquent son dernier état.

![Capture Grafana avec le débit Kafka et le retard de lecture](docs/screenshots/grafana-flux.jpg)

Le débit mesure l’activité du flux. Le retard mesure le travail restant pour le consommateur.

![Capture Grafana avec la durée des micro-lots, le CPU, la mémoire et la fraîcheur](docs/screenshots/grafana-ressources.jpg)

L’âge de la collecte aide à vérifier que les mesures sont récentes. L’âge de l’archive indique la date du dernier jour de données historiques.

| Panneau | Lecture et intérêt |
| --- | --- |
| Bronze | 10 752 lignes physiques, 5 376 par voie. Suivre le volume ingéré. |
| Silver | 6 048 lignes admises après contrôle. Suivre le volume utilisable. |
| Quarantaine | 4 704 lignes mises à part pour rattachement géographique non résolu. Identifier la perte de couverture. |
| Échec qualité | 0 si l’étape qualité réussit, 1 si elle échoue. Distinguer un contrôle bloquant de la quarantaine normale. |
| Échec du dernier run | 0 si le dernier run a réussi, 1 en cas d’échec. Vérifier l’état global. |
| Temps Spark | Secondes écoulées par étape. Repérer la partie la plus coûteuse. |
| Entrée Kafka | Lignes reçues par seconde côté Spark. Observer l’activité du flux. Zéro est attendu quand le flux est à jour et au repos. |
| Retard du consommateur | Écart entre la dernière position Kafka et la position lue. Un retard croissant indique des messages en attente. |
| Latence du micro-lot | Durée du déclenchement Spark en millisecondes. Quantifier la réactivité, même pendant la vérification d’un flux vide. |
| Âge de l’archive | Jours écoulés depuis la fin des données sources. Contextualiser le caractère historique de l’analyse. |
| CPU | Pourcentage d’utilisation par conteneur. Identifier les services qui sollicitent le processeur. |
| Mémoire | Mémoire utilisée par conteneur, en Mio. Repérer les services qui pèsent sur le budget RAM. |
| Âge de la collecte | Secondes depuis la dernière mesure publiée. Une baisse confirme l’arrivée d’une nouvelle mesure. Une hausse prolongée suggère une collecte interrompue. |

### Évaluation des prédictions

| Panneau | Lecture et intérêt |
| --- | --- |
| MAE | Moyenne de |prévision − observation| en mm. Donne la taille typique de l’erreur dans l’unité métier. |
| RMSE | Racine de la moyenne des erreurs au carré. Donne plus de poids aux grosses erreurs et complète la MAE. |
| Biais | Moyenne de prévision − observation. Une valeur négative signale une sous-estimation moyenne. |
| R² | 1 − somme des erreurs au carré divisée par la somme des écarts à la moyenne observée au carré. Une valeur négative indique un résultat inférieur à cette référence. |
| MAE humide et forte | MAE calculée sur les observations ≥ 1 mm et ≥ 20 mm. Évite que les nombreux jours secs masquent les difficultés les jours pluvieux. |
| Cas détectés | Nombre de cas observés au seuil pour lesquels la prévision franchit aussi le seuil. Rend visibles les épisodes ratés. |

Sur le test, le GBT retenu en validation donne une MAE de 3,560 mm et une RMSE de 7,357 mm. Les neuf cas de forte pluie du test échappent aux cinq candidats étudiés.

## Run the Casablanca pilot from VS Code

On the configured Windows laptop, open the **RainPulse** folder in VS Code.
Choose **Terminal > Run Task > RainPulse: run**. Alternatively, open a PowerShell
terminal in the project folder and run the same command directly.

```powershell
.\rainpulse.ps1 run
```

Keep the terminal open until the checks finish. The launcher starts the configured
Docker VM, restores its existing pilot swap files and stops RainPulse services
while the batch pipeline uses the Spark checkpoint. It checks the cached NASA
selection, processes Kafka and batch inputs, builds the Delta tables, trains and
evaluates the models and publishes to PostgreSQL. The HTML report opens first.
Superset and Grafana open after their checks finish. Startup can take several
minutes on the 1 GB VM. The default run executes stages sequentially on the host
with Spark in Docker. Use the Airflow task to schedule those stages through the DAG.

| Command | When to use it |
| --- | --- |
| `.\rainpulse.ps1 report` | Open the saved HTML report even when Docker is off. |
| `.\rainpulse.ps1 start` | Start the two dashboards and streaming from the latest completed results without retraining. |
| `.\rainpulse.ps1 dashboard` | Reopen the report and both dashboards while services are running. |
| `.\rainpulse.ps1 status` | Inspect the latest run and the two Compose projects. |
| `.\rainpulse.ps1 verify` | Check the report, SQL data, monitoring and all 13 Grafana queries after startup. |
| `.\rainpulse.ps1 run -Airflow` | Run the seven-task Airflow workflow and restore dashboards. Allow extra time and memory. |
| `.\rainpulse.ps1 stop` | Stop the pilot services and its Windows database. Keep the Docker VM, other projects and saved data intact. |

Use `-NoOpen` to print links without launching a browser. If a dashboard asks
for login, use `admin` and the local `RP_ADMIN` value in `data/phase5/.env`.
Keep that file private. The pilot uses historical Casablanca data. Zero Kafka
input and lag are expected once all queued records have been read.

This launcher uses the existing virtual environments, Docker images, archives,
PostgreSQL installation and private configuration on this laptop. For setup
details see [Phase 5](docs/PHASE5.md). A fresh clone needs those prerequisites.
For a failed stage, look in `data/phase5/<run ID>/` using the ID from
`data/phase5/state.json`. After correcting an error, retry `run`, or use
`start` if only dashboard startup failed.

Phase 1 provides a Windows-friendly Python workflow to discover NASA IMERG Final V07 granules, download original HDF5 files, and extract a geographic subset to Parquet. No Docker, Java, GPU or running service is needed. Phase 2 adds a [Docker pilot for Kafka Connect, Spark and Delta Lake](docs/PILOT.md).

## Windows with an SSH Docker VM

Continue with the [Phase 3 quality and analytics guide](docs/ANALYTICS.md) and [Phase 4 Spark MLlib experiment and results](docs/PHASE4.md) after completing the Docker pilot.

From the project root in PowerShell, run each command after the previous one succeeds.

```powershell
.\scripts\phase1.ps1 check
.\scripts\phase1.ps1 test
.\scripts\phase1.ps1 sample
.\scripts\phase1.ps1 discover
.\scripts\phase1.ps1 coverage
```

The launcher starts the configured `local-linux` VM when `docker-start.cmd` is available. The check validates the engine and Compose configuration. Test builds the image and runs 16 offline tests. Sample checks 100 Antarctic cells against a known public V07A cutout. It reads `data/fixtures/public-v07a.HDF5` if present or downloads a checksum-verified copy. Discovery queries NASA for the configured dates. Coverage checks all 48 UTC half-hour starts per configured day, ignoring sampling and download caps. It reports missing, duplicate and unexpected timestamps and the available product revisions. This checks catalogue entries only. No credentials are needed for these steps.

After creating your private `.env` as described below, use the following to acquire one granule and copy the VM data to a new local directory.

```powershell
.\scripts\phase1.ps1 fetch
.\scripts\phase1.ps1 export
```

SSH engines cannot mount Windows paths directly. The launcher uses Compose 2.24.4 or newer with `compose.vm.yml` and the persistent `rainpulse-observations` volume. Export copies that volume to `data/export-YYYYMMDD-HHMMSS/`. The VM uses the configuration baked into the image. After editing `configs/dev.toml`, repeat the test build. If the registry times out, retry the test command when the connection recovers.

## First run with Docker Desktop

Start Docker Desktop in Linux container mode. With Git and Docker Compose v2 installed, open PowerShell and run the following. The first build downloads Python and dependencies. No NASA token or local Python installation is needed for tests or discovery.

```powershell
git clone https://github.com/Amaligoulalen/RainPulse.git
cd RainPulse
docker compose run --build --rm rainpulse
docker compose run --rm rainpulse python -m src.extraction discover
```

Expect 16 tests and `OK`, then a JSON line containing a NASA HDF5 URL. The container exits after each command. Phase 1 is a command-line tool with no web page or dashboard. If Docker cannot connect to the engine, wait for Docker Desktop to finish starting and run `docker info`.

For real data, follow the Earthdata account instructions below, copy `.env.example` to `.env` and save your token there. Compose reads it automatically. Then run

```powershell
docker compose run --rm rainpulse python -m src.extraction fetch
Get-ChildItem data/samples -Recurse -Filter *.parquet
```

The data directory persists on the laptop. Configuration files are mounted read-only in the container. After pulling code changes, repeat the test command with `--build`. Avoid sharing expanded Compose configuration or container inspection output because they can include your token.

## Alternative local Python setup from PowerShell

From the repository root, create an isolated Python 3.11 environment. Calling its interpreter directly avoids script activation policy changes.

```powershell
py -3.11 -m venv .venv
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements.txt
& $py -m unittest discover -s tests -v
& $py -m src.extraction discover
```

The tests run offline. Discovery queries NASA CMR without credentials and prints JSON lines containing public granule URLs.

### Download a first subset

1. Create an [Earthdata Login](https://urs.earthdata.nasa.gov/). Authorize GES DISC access when prompted by opening a discovered URL while signed in. Generate a user token in your Earthdata profile.
2. Run the following once, paste the token after `EARTHDATA_TOKEN=` in the editor and save. Existing environment variables take precedence. Never commit or share the token.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
notepad .env
& $py -m src.extraction fetch --config configs/dev.toml
```

The default is one global file starting at 00:00 UTC on 1 January 2024. The extractor retains only centres inside a small Casablanca-area rectangle. Expect 16 cells on a complete 0.1° grid. This is a smoke test, insufficient for daily totals or modelling.

To repeat extraction from a local file without NASA access, keep its original name.

```powershell
$file = Get-ChildItem data/raw/*.HDF5 | Select-Object -First 1
& $py -m src.extraction extract --file $file.FullName
& $py -c "import pathlib,pyarrow.parquet as pq; p=next(pathlib.Path('data/samples').rglob('*.parquet')); print(p, pq.ParquetFile(p).read().slice(0,3).to_pylist())"
```

### Change the experiment

Copy `configs/dev.toml` to `configs/local.toml` and pass `--config configs/local.toml`. Dates are inclusive UTC days. Set `max_granules = 0` for all matches, up to 48 files per day at native cadence. Check disk space and network costs before increasing the period. Review discovery output for gaps.

- Coordinates are west, south, east, north. Spatial stride keeps every nth centre on each axis, beginning at the first included centre.
- Temporal sampling selects interval starts at multiples of the configured minutes since the first midnight. A 60-minute step omits half the observations. It does **not** produce hourly totals.
- Batch size bounds buffered output rows. Replay speed controls the simulated stream. Only the verified product family passes configuration validation.
- Local extraction applies spatial settings to the specified file regardless of date or sampling schedule. Use a separate `--data` directory per experiment to avoid mixing runs. Reprocessing the same source and selection replaces that Parquet file.
- On HTTP 401/403 or an HTML login response, renew the token and verify GES DISC access. On a corrupt cached file, move it aside and rerun fetch. Avoid concurrent writers to the same output.

## Project guide

[Phase 5 local dashboard, database and services](docs/PHASE5.md) includes a standalone preview and Windows PostgreSQL option.

[Architecture](docs/ARCHITECTURE.md) · [Compatibility](docs/COMPATIBILITY.md) · [NASA sources and methodology](docs/DATA_SOURCES.md) · [Schema](docs/DATA_DICTIONARY.md) · [Progress](docs/PROGRESS.md)

RainPulse is an individual engineering project covering ingestion, quality, analytics, ML, orchestration, visualization and governance.
