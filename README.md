# inconfidente-ingest-data

![Python](https://img.shields.io/badge/python-3.12-blue)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791)

Data-ingestion layer for the **Inconfidente** Text-to-SQL project. It downloads
raw public-finance JSON from the Minas Gerais municipal transparency portal and
loads it into a PostgreSQL **star schema** (`despesas`, `receitas`,
`licitações`, and related tables) in the `transparencia` database.

This is the source of the data that the downstream projects query:
[`inconfidente_agent`](../inconfidente_agent) and
[`inconfidente_benchmark`](../inconfidente_benchmark) run their SQL against a
database populated from here, and
[`inconfidente-finetuning`](../inconfidente-finetuning) verifies its dataset by
executing gold SQL against `transparencia`.

## Pipeline

```
transparency portal  ──download_transparencia.py──▶  data/<municipio>/*.json
        │                                                     │
        └───────────────────────── ingest_transparencia.py ──▶ PostgreSQL (transparencia)
```

1. **Download** — `download_transparencia.py` reads the per-municipality
   endpoints from `transparency_portal_urls.json` and writes raw JSON under
   `data/<municipio>/`.
2. **Ingest** — `ingest_transparencia.py` parses those JSON files and loads them
   into the `transparencia` star schema.

## Project structure

```
.
├── docker-compose.yml                          # PostgreSQL 15 + pgAdmin
├── docker-compose.override.yml                 # Local volume override (git-ignored)
├── download_transparencia.py                   # Portal downloader
├── ingest_transparencia.py                     # JSON → PostgreSQL loader
├── transparency_portal_urls.json               # Per-municipality endpoints
├── tiradentes_transparencia.postman_collection.json  # API reference (Postman)
├── pyproject.toml                              # Manifest (deps, tooling)
└── data/                                       # Downloaded JSON (git-ignored, ~1 GB+)
```

## Prerequisites

- **Python 3.11+** and the **uv** package manager
  ([install](https://docs.astral.sh/uv/getting-started/installation/))
- **Docker** + **Docker Compose** (to run PostgreSQL and pgAdmin)

## Quick start

### 1. Bring up the database

```bash
docker compose up -d
```

This starts:

| Service    | Image             | Port | Credentials                         |
|------------|-------------------|------|-------------------------------------|
| PostgreSQL | `postgres:15`     | 5432 | `admin` / `admin`, db `transparencia` |
| pgAdmin    | `dpage/pgadmin4`  | 8080 | `admin@admin.com` / `admin`         |

> `docker-compose.override.yml` is machine-specific (it points the Postgres
> volume at a pre-populated external volume) and is git-ignored. Remove or adapt
> it if you want a fresh volume.

### 2. Download portal data

```bash
uv sync
uv run download_transparencia.py                              # all municipalities, default year
uv run download_transparencia.py --municipio tiradentes       # a single municipality
uv run download_transparencia.py --exercicio 2025 --workers 8 # specific year, more parallelism
```

Downloaded JSON lands in `data/<municipio>/`.

### 3. Ingest into PostgreSQL

```bash
uv run ingest_transparencia.py --exercicio 2025 --municipio tiradentes
```

By default the loader connects to
`postgresql://admin:admin@localhost:5432/transparencia`, matching the
`docker-compose.yml` service above.

## Command-line options

### `download_transparencia.py`

| Flag           | Default | Description                                  |
|----------------|---------|----------------------------------------------|
| `--exercicio`  | `2024`  | Fiscal year to download                      |
| `--municipio`  | *(all)* | Restrict to a single municipality            |
| `--workers`    | `4`     | Number of parallel download workers          |
| `--chunk-days` | `31`    | Date-range chunk size (days) per request     |

### `ingest_transparencia.py`

| Flag          | Default | Description                        |
|---------------|---------|------------------------------------|
| `--exercicio` | `2025`  | Fiscal year to ingest              |
| `--municipio` | *(all)* | Restrict to a single municipality  |

## Notes

- The `data/` directory (~1 GB+ of raw JSON) is **git-ignored** — it is
  regenerable via `download_transparencia.py`.
- `tiradentes_transparencia.postman_collection.json` documents the underlying
  portal API and is useful when adding new endpoints to
  `transparency_portal_urls.json`.
