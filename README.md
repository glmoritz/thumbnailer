# Thumbnailer

Dockerized producer/consumer pipeline that scans a source photo album, produces resized images, and writes GPS metadata to XMP sidecars. It uses Redis for queues and Postgres to track processing state.

## Architecture

```
Source Dir ──► Producer ──► Redis queues ──► worker-resize   ──► Dest Dir (JPEG thumbnails)
                                         └──► worker-metadata ──► Dest Dir (.xmp sidecars)
                                PostgreSQL (tracks mtime/size per file, marks completion)
```

| Service | Role |
|---|---|
| `producer` | Walks the source directory, enqueues new/changed files |
| `worker-resize` | Pulls from the resize queue, calls ImageMagick to downscale |
| `worker-metadata` | Pulls from the metadata queue, calls ExifTool to write XMP sidecars |
| Redis | Message broker (queues) |
| PostgreSQL | Tracks per-file processing state and deduplicates work |

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/) (v2)
- A running Redis instance and a running PostgreSQL instance  
  (you can use external services or uncomment the bundled `redis` / `postgres` services in `docker-compose.yml`)

## Quick Start

### 1. Configure the environment

Create a `.env` file in the project root (copy the table below as a starting point):

```dotenv
# --- Paths (required) ---
EXT_SOURCE_DIR=/path/to/your/photos      # host path mounted read-only as /data/source
EXT_DEST_DIR=/path/to/output             # host path mounted read-write as /data/dest

# --- External services ---
REDIS_URL=redis://redis:6379/0
DB_HOST=postgres
DB_PORT=5432
POSTGRES_USER=thumbnailer
POSTGRES_PASSWORD=thumbnailer
POSTGRES_DB=thumbnailer

# --- Tuning (optional, shown with defaults) ---
RESIZE_MAX=1024          # longest edge in pixels for thumbnails
RESIZE_WORKERS=2         # parallel worker processes in the resize container
METADATA_WORKERS=2       # parallel worker processes in the metadata container

# --- Timezone (optional) ---
PHOTO_TIMEZONE=UTC       # IANA name used to interpret naive EXIF timestamps, e.g. America/Sao_Paulo

# --- Reitti GPS enrichment (optional, leave REITTI_DB_HOST empty to disable) ---
REITTI_DB_HOST=
REITTI_DB_PORT=5432
REITTI_DB_USER=
REITTI_DB_PASSWORD=
REITTI_DB_NAME=reitti
REITTI_USER_ID=1
```

### 2. (Optional) Start bundled Redis and PostgreSQL

If you do not have external Redis/PostgreSQL instances, uncomment the `redis` and `postgres` service blocks in `docker-compose.yml`, then make sure `REDIS_URL`, `DB_HOST`, and the `POSTGRES_*` variables in `.env` point to those services.

### 3. Build and run

```bash
docker compose up --build
```

This starts the producer, resize workers, and metadata workers simultaneously.  
The producer exits when the scan is complete; the workers keep running and drain the queues.

To run only specific services:

```bash
# Start only the workers (assumes Redis and Postgres are already available)
docker compose up worker-resize worker-metadata
# Then trigger a producer run
docker compose run --rm producer
```

To scale worker containers:

```bash
docker compose up --scale worker-resize=4 --scale worker-metadata=2
```

## Configuration Reference

### Required variables

| Variable | Description |
|---|---|
| `EXT_SOURCE_DIR` | Host path to the source photo library (mounted read-only) |
| `EXT_DEST_DIR` | Host path where thumbnails and XMP sidecars are written |

### Service connection variables

| Variable | Default | Description |
|---|---|---|
| `REDIS_URL` | `redis://redis:6379/0` | Redis connection URL |
| `DB_HOST` | `postgres` | PostgreSQL hostname |
| `DB_PORT` | `5432` | PostgreSQL port |
| `POSTGRES_USER` | `thumbnailer` | PostgreSQL user |
| `POSTGRES_PASSWORD` | `thumbnailer` | PostgreSQL password |
| `POSTGRES_DB` | `thumbnailer` | PostgreSQL database name |

### Processing variables

| Variable | Default | Description |
|---|---|---|
| `RESIZE_MAX` | `1024` | Maximum pixel dimension (longest edge) for output thumbnails |
| `RESIZE_WORKERS` | `2` | Parallel worker processes inside the resize container |
| `METADATA_WORKERS` | `2` | Parallel worker processes inside the metadata container |
| `PHOTO_TIMEZONE` | `UTC` | IANA timezone name used to interpret naive EXIF timestamps (no `OffsetTimeOriginal` tag) |

### Reitti GPS enrichment (optional)

When a photo has no GPS data, the metadata worker can look up the device's location from an external [Reitti](https://github.com/niccokunzmann/reitti) PostgreSQL database. The worker queries `raw_location_points` for the closest point within ±5 minutes of the photo's `DateTimeOriginal`/`CreateDate` and writes the coordinates into the XMP sidecar.

Leave `REITTI_DB_HOST` empty (the default) to disable the feature entirely.

| Variable | Default | Description |
|---|---|---|
| `REITTI_DB_HOST` | _(empty — disabled)_ | Hostname of the Reitti PostgreSQL instance |
| `REITTI_DB_PORT` | `5432` | Reitti PostgreSQL port |
| `REITTI_DB_USER` | _(empty)_ | Reitti database user |
| `REITTI_DB_PASSWORD` | _(empty)_ | Reitti database password |
| `REITTI_DB_NAME` | `reitti` | Reitti database name |
| `REITTI_USER_ID` | `1` | `user_id` in `raw_location_points` to match |

## Behaviour Notes

- The producer only enqueues a file when it is new or when its `mtime` or size has changed since the last run.
- If a worker crashes mid-job the producer will re-enqueue stalled tasks on the next run (destination file missing but database record exists).
- Resized images are written to the destination directory preserving the original relative path.
- XMP sidecars are written alongside the destination thumbnail with the same base name and an `.xmp` extension.
