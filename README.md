# Airflow DAG Environment

For deployment as one Git DAG bundle, see [dags/README.md](dags/README.md).
The `dags/` directory contains both DAGs, their shared code, the DGM1 Metalink,
and a separate [DAG requirements file](dags/requirements.txt).

To publish the bundle to the separate DAG repository, use the manual **Publish
DAGs** GitHub Actions workflow. It exports source `main`, placing the contents of
`dags/` at the destination root alongside the SBOMs and license files, and commits
the differences onto destination `main`. Configure the **`DAG_PUBLISH_TOKEN`**
Actions secret first; see [publication setup and behavior](docs/DAG_PUBLICATION.md).
Publication runs only after the test suite passes on the exported commit.

The **CI** workflow runs the same test suite for every pull request and push to
`main`. To run it locally in the Airflow environment from `init.sh`:

```bash
pip install -r s3-gui/requirements.txt pytest
python -m pytest -q
```

Apache Airflow runs **locally** (not in Docker). Only the processing tasks run inside Docker containers via `DockerOperator`. The `docker-compose.yaml` starts supporting services only: **LocalStack S3** and the **S3 GUI**.

## Prerequisites

- Linux or WSL on Windows
- Docker Engine with Compose support (for tasks and LocalStack)
- Python 3.12

## First start

1. Run the init script to create the venv and install Airflow:
   ```bash
   ./init.sh
   ```

2. Copy the environment file and set `CITYJSON_WORK_DIR` to an absolute host path:
   ```bash
   cp .env.example .env
   ```

## Running

In VSCode a new terminal activates the venv and exports `.env` automatically via `start.sh`. Otherwise source it manually:
```bash
source start.sh
```

Start LocalStack S3:
```bash
docker compose up -d
```

Start Airflow:
```bash
airflow standalone
```

The S3 clients are configured through the project-specific Airflow connection
environment variable `AIRFLOW_CONN_DET_RG_S3` from `.env`. Both DAGs use this
explicit connection while selecting their own buckets through DAG parameters.

Each value is an Airflow AWS connection encoded as one line of JSON. The DAGs
validate their named connection before creating an S3 client, so a missing or
mistyped connection does not fall back to process-wide `AWS_*` credentials.

- Airflow UI: <http://localhost:8080> — username `admin`, password in `.airflow/simple_auth_manager_passwords.json`
- S3 GUI: <http://localhost:3000>

## DAG: `digital_twin_pipeline`

Processes a CityGML ZIP from S3 through the full pipeline and uploads results back to S3.

**Pipeline:**

1. `ensure_dirs` → `download` → `extract_zip` → `gml_to_cityjson` → `enrich`
2. From `enrich` (parallel):
   - `json_to_3dtiles`
   - `json_to_citygml`
3. `gzip_outputs` encodes the 3D Tiles, address database, and CityGML after both conversions.
4. `publish_outputs` stages, verifies, and publishes them with their original keys and
   `Content-Encoding: gzip` so browsers decode them automatically.
5. `cleanup` runs after publication.

**Trigger parameters:**

| Parameter | Description |
|---|---|
| `bucket` | S3 bucket containing the input ZIP |
| `key` | Key (path) of the ZIP in the bucket |
| `tiles_output_bucket` | S3 bucket for 3D Tiles output |
| `gml_output_bucket` | Dedicated S3 bucket whose contents are replaced by the CityGML output |
| `source_crs` | Source CRS (default: UTM zone 32 / GRS80) |
| `municipality_key` | Municipality key used to restrict enrichment to one city (default: `09362000`, Regensburg) |
| `age_zones_key` | Optional key of the Baualtersklassen GeoPackage in the input bucket |
| `geothermal_key` | Optional key of the geothermal GeoPackage in the input bucket |
| `skip_cleanup` | Keep the complete run workspace after successful uploads for debugging (default: `false`) |

To do a test run, upload a ZIP to S3 via the S3 GUI. To include the
optional enrichment datasets, also upload `test_data/Baualtersklassen.gpkg`
and/or `test_data/Geothermie.gpkg` and set their object keys in
`age_zones_key` and `geothermal_key`. Then trigger the DAG from the Airflow UI.
Set `skip_cleanup` to `true` to retain the downloaded inputs and generated
artifacts after a successful run. Failed runs retain their artifacts regardless.
Output buckets are never cleared up front. All outputs are first uploaded to a
run-specific staging prefix, verified, and only then copied into place;
objects not part of the new output are deleted last. A failed upload leaves
the previous outputs live. See "Publication to the output buckets" in
[dags/README.md](dags/README.md#publication-to-the-output-buckets).

## DAG: `dgm1_terrain_pipeline`

Converts all 368 DGM1 GeoTIFFs referenced by
`dags/dgm1.meta4` into an EPSG:4326 Cesium Quantized Mesh terrain tileset at zoom
levels 0 through 18.

The full-only pipeline:

1. Parses the Metalink, removes its repeated URLs, and attaches the reference
   size and SHA-256 that the Bayerische Vermessungsverwaltung publishes for
   every tile in its own Metalinks (`DGM1_REFERENCE_METALINKS`, fetched over
   HTTPS from geodaten.bayern.de). The run fails if any tile has no reference.
2. Downloads the TIFFs with bounded concurrency, retries, and `.part` file
   resume support. A file whose size or SHA-256 differs from the reference is
   discarded and the task fails; an existing file is reused only if it matches.
3. Uses digest-pinned GDAL 3.13.2 Docker tasks (the repository's own
   [GDAL image](#gdal-image)) to inspect every TIFF, calculate SHA-256 hashes
   (cross-checked against the reference again), and build a VRT mosaic.
4. Warps the mosaic horizontally into an EPSG:4326 Float32 elevation grid
   with GDAL's bilinear resampling. The Python worker memory-maps this grid.
5. Generates both Cesium root tiles and the regional TMS pyramid through zoom
   18. The worker samples a 65 × 65 grid per tile. At zooms 8–18, pydelatin
   simplifies the mesh with a 0.25 m vertical error tolerance before the worker
   restores shared edge samples. Coarser levels retain the regular grid for
   Earth curvature. Missing samples use zero metres. quantized-mesh-encoder
   writes raw tiles with oct-encoded vertex normals.
6. Validates zoom coverage, representative low/middle/high tiles, Quantized
   Mesh structure, normal extensions, and the local HTTP loading contract used
   by `CesiumTerrainProvider.fromUrl(...)`.
7. Gzip-encodes each validated tile and `layer.json` under its original filename.
8. Stages the encoded files with `Content-Encoding: gzip` in the output bucket, verifies
   the staged set, copies the tiles into place, switches `layer.json` last,
   and then deletes stale objects.

The VRT references the original EPSG:25832 GeoTIFFs. Allow four bytes per
reprojected raster pixel in the run workspace for the temporary elevation grid.
DHHN2016 heights are preserved without a vertical transformation.

Trigger parameters:

| Parameter | Description |
|---|---|
| `terrain_output_bucket` | Dedicated S3 bucket whose contents are replaced by the validated terrain tileset |
| `skip_cleanup` | Keep the complete run workspace after successful publication for debugging (default: `false`) |

The output bucket must already exist. It is never cleared up front: the new
tileset is published only after local validation passes and the staged upload
is complete, and `layer.json` is switched last so a new Cesium client cannot
discover a partially uploaded replacement. A failed upload leaves the previous
tileset live. Failed runs always retain their workspace.
Successful runs retain it when `skip_cleanup` is `true`.

Large source lists, hashes, and raster data are stored in the run workspace,
not XCom. Concurrency can be adjusted with `DGM1_DOWNLOAD_WORKERS`,
`DGM1_TERRAIN_WORKERS`, and `DGM1_UPLOAD_WORKERS`.

Data attribution embedded in `layer.json`:

> Bayerische Vermessungsverwaltung – www.geodaten.bayern.de
>
> Source DGM1 data converted to Cesium Quantized Mesh; DHHN2016 heights
> preserved without vertical transformation.

The Bavarian DGM1 source data is provided under CC BY 4.0. The project remains
licensed under LGPL-3.0-or-later; the terrain conversion libraries retain their upstream
licenses (pydelatin and quantized-mesh-encoder are MIT).

## GDAL image

The terrain DAG's GDAL tasks (`inspect_sources`, `build_vrt`) run
`ghcr.io/csi-foxbyte/regensburg-gdal`, built from
[`images/gdal/Dockerfile`](images/gdal/Dockerfile): the OSGeo image
`ghcr.io/osgeo/gdal:alpine-small-3.13.2`, pinned by digest, with the Alpine
security updates published since OSGeo built it. GDAL itself, the entrypoint,
environment and user are unchanged. Each build gets a unique tag,
`<GDAL version>-build-<run id>-<attempt>`, and `GDAL_IMAGE` in
[`dags/pipeline/config.py`](dags/pipeline/config.py) pins it by digest.

To build and pin a new image, run **Actions → Build GDAL image → Run workflow**
on `main`. The workflow:

1. Builds `linux/amd64` with the base image and `REFRESH_EPOCH` from the
   workflow and pushes it with a BuildKit SBOM and provenance attestation.
2. Runs `gdalinfo --version` in the pushed image without a network as UID
   50000, GID 0.
3. Scans the pushed image with a digest-pinned Trivy and stops on any HIGH or
   CRITICAL vulnerability that has a fix, and on secrets.
4. Pins the new `image:tag@digest` in `dags/pipeline/config.py` and
   `sbom.config.json` ([`scripts/pin_gdal_image.py`](scripts/pin_gdal_image.py))
   and commits that to `main`. The push fails if `main` moved since the
   dispatch; run the workflow again then.

The pin commit does not publish the DAGs; run **Publish DAGs** afterwards.
To pick up Alpine fixes published after the last build, raise `REFRESH_EPOCH`
in [`.github/workflows/gdal-image.yml`](.github/workflows/gdal-image.yml)
(it is part of the build cache key). To move to another GDAL release, change
`GDAL_VERSION` and `BASE_IMAGE` there and the matching defaults in the
Dockerfile. Airflow workers pull the image without credentials, so the GHCR
package must be public.

## Software bill of materials

The checked-in [`SBOM.cdx.json`](SBOM.cdx.json) is a CycloneDX 1.6 inventory;
[`SBOM.csv`](SBOM.csv) provides the same components in a review-friendly table.
[`SPDX_source.spdx.json`](SPDX_source.spdx.json) lists the tracked source files
and their hashes. Refresh it after source changes with
`python3 scripts/generate-source-spdx.py`; file level license conclusions remain
unknown until reviewed. The DAG export gets its own SPDX file because its layout differs.
Generate both files with the Python tooling in an isolated environment:

```bash
python3 -m venv .sbom-env
.sbom-env/bin/python -m pip install -r requirements-sbom.txt
.sbom-env/bin/python scripts/generate_sbom.py
```

By default the generator reads package metadata from the installed `.airflow-env`.
Run `./init.sh` first, or pass `--python /path/to/python` to use another equivalent
Airflow environment. Only the dependency closure of the packages imported by the
two DAGs is retained; local development services and the S3 GUI are excluded. The
generator also adds the pipeline container images declared in `sbom.config.json`.
Container contents are not expanded; keep `sbom.config.json` synchronized with
`dags/pipeline/config.py` (the tests check this; the GDAL image workflow updates
both). Regenerate the SBOMs after a pin, before publishing.

## LocalStack S3

- Host endpoint: `http://localhost:4566`
- Default bucket: `external-downloads` (configurable via `S3_BUCKET` in `.env`)
- S3 GUI: <http://localhost:3000>

For LocalStack, point `AIRFLOW_CONN_DET_RG_S3` at `http://localhost:4566`. The
supporting containers use the separately scoped `LOCALSTACK_S3_*` variables,
while the GUI uses `S3_GUI_*`; none of these are used implicitly by the DAGs.

### S3 GUI access

The S3 GUI is a local development helper without login. It can upload, download,
delete, and clear every bucket in `S3_BUCKET_NAMES` with the `S3_GUI_*`
credentials, which may point to production object storage. Therefore:

- Compose publishes it on `127.0.0.1` only, and the app binds to `127.0.0.1` when
  run directly (`S3_GUI_HOST`; the container image sets `0.0.0.0` internally so
  the published port works). Do not expose it on other interfaces or behind a
  public proxy.
- State-changing requests (upload, ZIP upload, delete, clear, export) require a
  per-session CSRF token embedded in the page. Reload the page if the helper was
  restarted. Set `S3_GUI_SECRET_KEY` to keep sessions valid across restarts.
- The container runs as an unprivileged user (UID 10001).

### Download a bucket through the S3 GUI

Select a bucket and click **Prepare bucket ZIP**. The helper prepares the entire
bucket in the background, including objects from every listing page, and shows
progress. You can close the tab and return to the bucket later. When preparation
finishes, click **Download bucket ZIP**.

The archive preserves object paths and uses ZIP64 for large files. Preparation
has no overall HTTP request timeout. Completed files support HTTP range requests
so a browser or download manager can resume an interrupted transfer. A proxy or
network can still interrupt a transfer; range support allows retrying from the
last downloaded byte while the export remains available.

The helper prepares one export at a time and stores uncompressed ZIPs in its
temporary directory, so allow roughly the bucket's size in free disk space per
retained export. Exports expire 24 hours after preparation or the latest download
request; expired files are removed on the next GUI request. Keep the helper
running: restarting it loses the in-memory job registry and requires preparing
a new export. This background worker is intended for the helper's existing
single-process setup.

After updating the helper code, rebuild it with `docker compose up -d --build s3-gui`.

## Debugging

Test a single task:
```bash
airflow tasks test digital_twin_pipeline download_file_task 2026-01-01
```

For `DockerOperator` issues, run the container directly to isolate from Airflow.
The pipeline runs every processing container without a network, so add
`--network none` to reproduce its behaviour:
```bash
docker run --rm --network none \
  -v "<ABS_WORK_DIR>:/work" \
  -e INPUT_DIR=/work/json \
  -e OUTPUT_DIR=/work/3d_tiles \
  ghcr.io/csi-foxbyte/cityjson-to-3d-tiles:latest
```

## Stop / Reset

```bash
# Stop LocalStack
docker compose down

# Full reset including S3 data
docker compose down -v
```
