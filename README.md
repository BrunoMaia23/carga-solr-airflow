[Português (Brasil)](README.pt-br.md)

# CSV load into Solr with Airflow

A weekly Airflow DAG cleans a CSV of students with pandas and indexes it into Apache Solr. The whole stack runs locally on Docker Compose: Airflow with CeleryExecutor, a Redis broker, a PostgreSQL metastore, one Celery worker and Solr. Built in July 2025 for a technical challenge.

What it shows: Airflow DAG design with plain-Python tasks, a distributed executor on Docker Compose, idempotent loading into Solr, and an honest list of what a production version needs.

It is a small batch load, kept as delivered, with no automated tests and no CI yet. [What I would change today](#what-i-would-change-today) lists what is missing.

## Quickstart

Requires Docker with Compose.

```bash
git clone https://github.com/BrunoMaia23/carga-solr-airflow.git
cd carga-solr-airflow/docker
docker compose -f docker-compose-solr.yml up -d
docker compose -f docker-compose-airflow.yml up --build -d
```

- Airflow UI: http://localhost:8080
- Solr admin: http://localhost:8983/solr

> [!WARNING]
> Local demo only. The compose file creates a default admin account for the Airflow UI and carries fixed passwords and a fixed Fernet key. Sign in with the account defined in `docker/docker-compose-airflow.yml`, keep both ports on your own machine and do not reuse those values anywhere.

Airflow needs about two minutes to start. The DAG `solr_pipeline` starts unpaused and runs once by itself; use Trigger DAG to run it again. In the Solr admin, open `alunos_collection` and query `q=*:*`: the sample file gives 78 documents.

To stop:

```bash
docker compose -f docker-compose-airflow.yml down
docker compose -f docker-compose-solr.yml down
```

The two tasks also run without Airflow. From the repository root (`cd ..` if you are still in `docker/`):

```bash
pip install pandas pysolr
python scripts/format_csv.py data/alunos.csv data/alunos_clean.csv
python scripts/load_to_solr.py http://localhost:8983/solr/alunos_collection data/alunos_clean.csv
```

_Last checked against the code in December 2026; the stack was not re-run for this update._

## Architecture

```mermaid
flowchart LR
    csv["data/alunos.csv<br/>78 synthetic rows"] --> fmt
    subgraph dag["DAG solr_pipeline, weekly"]
        fmt["format_csv<br/>pandas"] --> clean["data/alunos_clean.csv"] --> load["load_to_solr<br/>pysolr"]
    end
    load --> solr[("Solr 8.11<br/>alunos_collection")]

    sched["Airflow container:<br/>scheduler (+ webserver)"] -- "scheduler queues tasks" --> redis[("Redis<br/>broker")]
    redis --> worker["Celery worker"]
    worker -. "runs" .-> fmt
    worker -. "runs" .-> load
    sched --- pg[("PostgreSQL<br/>metastore and result backend")]
    worker --- pg
```

Five containers: PostgreSQL, Redis, Solr, one Airflow container that runs the webserver and the scheduler, and one Celery worker. The folders `airflow/dags`, `scripts` and `data` are mounted into both Airflow containers.

| Path | What it is |
| --- | --- |
| `airflow/dags/solr_pipeline_dag.py` | The DAG: two `PythonOperator` tasks in sequence |
| `scripts/format_csv.py` | Cleaning task (pandas) |
| `scripts/load_to_solr.py` | Load task (pysolr) |
| `docker/` | Two compose files and `requirements.txt` |
| `data/alunos.csv` | Synthetic input |

## Decisions

- **Tasks are plain Python functions.** `format_csv` and `load_to_solr` take paths and a URL as arguments and have a command-line entry. The DAG only wires them together, so they can be run and debugged without Airflow.
- **Re-running does not duplicate.** The Solr document id is the student's name plus the birth date, so a second load overwrites the same documents. It holds here because the 78 rows have 78 distinct name-and-date pairs. With real people it would merge two students who share both, so real data needs a real key.
- **Cleaning drops rows, it does not repair them.** Rows without a name or a birth date are removed, names are trimmed and title-cased, dates that do not parse are removed, and the log says how many rows each rule dropped.
- **An age check is switched off, and the code says so.** The script computes the age from the birth date. A filter that compared it with the age column is commented out because it removed every row: the ages in the file do not match the birth dates (first row: 10 declared, 12 computed in the committed output). Solr receives the declared age.
- **One retry, no backfill.** Each task retries once after five minutes. The schedule is weekly and catch-up is off.
- **CeleryExecutor for two tasks.** It is more machinery than two sequential tasks need. A LocalExecutor would run the same DAG without Redis and without a separate worker.

## What I would change today

1. **Test the cleaning step.** pytest cases for a missing name, an invalid date and name normalisation. The age calculation reads today's date; it should take a reference date so the output is reproducible.
2. **Check the data before loading.** Today a row that fails conversion is printed and skipped, and the task still succeeds. I would compare rows in with rows out, check that the id is unique and fail the task on a breach. The age rule would come back as a check with a tolerance, not as a filter.
3. **Pin versions.** Airflow is pinned to 2.5.1; Solr (8.11) and PostgreSQL (13) follow minor or major tags; Redis uses `latest`. pandas and pysolr are installed unpinned with pip every time a container starts. I would build one image from a pinned requirements file.
4. **One compose file.** The Airflow compose file already declares the Solr service, so the separate Solr file duplicates it. I would keep one file and order start-up by health checks, not by a fixed 20-second sleep.
5. **No generated data in git.** `data/alunos_clean.csv` is the output of the first task and is tracked.
6. **Configuration out of the compose file.** Passwords and the Fernet key would move to an untracked env file, with an example file beside it.
7. **An explicit Solr schema.** The core is created with Solr's default configset, which guesses field types from the data it receives.

## Data

`data/alunos.csv` is synthetic and the students are fictional: 78 rows and 8 columns (name, declared age, grade, average mark, address, father's name, mother's name, birth date), with placeholder values such as "Alice", "John Doe" and "123 Main St". Grades run from 4 to 6, declared ages from 9 to 11 and birth dates from August 2012 to March 2014. There are 70 distinct first names and no repeated name-and-birth-date pair.

## Authorship

All the code landed in five commits on 14 and 15 July 2025, all authored by me. Later commits change only this README.

This README was drafted in December 2026 with an AI pair engineer (Claude Code) in a multi-agent workflow. Who does what is in [how I work with AI](https://github.com/BrunoMaia23/BrunoMaia23/tree/main/how-i-work-with-ai).
