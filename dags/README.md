# Regensburg DAG bundle

This directory is one self-contained Airflow DAG bundle:

```text
dags/
├── digital_twin_pipeline.py
├── dgm1_terrain_pipeline.py
├── pipeline/                 # Shared operators, tasks, and configuration
├── dgm1.meta4                # DGM1 source Metalink
├── requirements.txt
├── README.md
└── .airflowignore
```

`digital_twin_pipeline` converts a CityGML ZIP from S3 into enriched CityGML,
3D Tiles, and an address database. `dgm1_terrain_pipeline` downloads the DGM1
sources listed in the Metalink and publishes a Cesium Quantized Mesh terrain
tileset. Both DAGs are triggered manually.

## Airflow environment and dependencies

The project is currently tested with Airflow 3.1.7 and Python 3.12 on Linux.
Install [requirements.txt](requirements.txt) in the environments that parse
and execute the DAGs. It declares the Amazon, Docker, and Standard providers,
plus the Docker SDK imported by the shared operator. Processing tools such as
GDAL and the CityJSON converters run in their own Docker images. Terrain mesh
generation uses NumPy, pydelatin, and quantized-mesh-encoder in the worker's Python environment.

Install `apache-airflow-providers-git` in the Airflow deployment to use
`GitDagBundle`, and make the Git executable available there. Fetching a bundle
does not install its Python requirements; install these when building or
provisioning the Airflow environment.

For example, from the bundle directory (`dags/` in the development repository,
or the published repository root), using the project's current runtime:

```bash
AIRFLOW_VERSION=3.1.7
PYTHON_VERSION=3.12
python -m pip install "apache-airflow==${AIRFLOW_VERSION}" \
  apache-airflow-providers-git \
  -r requirements.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
```

Use the Airflow and Python versions of your target deployment for these values.
Keeping Airflow explicitly pinned in the install command prevents dependency
resolution from upgrading the deployment's Airflow version.

## Git bundle configuration

Configure `AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST` in the Airflow
deployment, replacing the repository URL and tracking branch:

```bash
export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[
  {
    "name": "regensburg",
    "classpath": "airflow.providers.git.bundles.git.GitDagBundle",
    "kwargs": {
      "repo_url": "https://github.com/csi-FOXBYTE/Regensburg_DigitalerEnergieZwilling_DAGs.git",
      "tracking_ref": "main"
    }
  }
]'
```

This selects both DAGs and their shared files from the same Git revision.
The published repository root is the bundle, so no `subdir` is needed. To use the
development repository instead, change `repo_url` and add `"subdir": "dags"`.
For private repositories, configure authentication through the Git provider's
Airflow connection. See the [Git bundle documentation](https://airflow.apache.org/docs/apache-airflow-providers-git/stable/bundles/index.html).

The default Metalink path resolves relative to this bundle's code, so it works
in versioned checkouts without depending on the original repository location.

## Runtime prerequisites

- Workers need access to a Docker daemon and permission to pull the processing
  images declared in [pipeline/config.py](pipeline/config.py). The GDAL image
  (`ghcr.io/csi-foxbyte/regensburg-gdal`) is the OSGeo GDAL image with current
  Alpine security updates, built and pinned by the development repository.
- `CITYJSON_WORK_DIR` must be writable by the Airflow task user and visible at
  the same absolute path to every worker running this bundle and to the Docker
  daemon. Each Docker task bind-mounts its run directory at `/work`. For workers
  running in containers, mount this shared directory at the same path inside
  the workers and on the Docker host. Processing containers use the worker's
  UID and GID.
- Processing containers (citygml-tools, enrichment, CityJSON to 3D Tiles,
  GDAL) run with `network_mode="none"`: they only read and write the
  mounted run directory, so a crafted input cannot make them contact S3, the
  internal network, or the internet. Downloads and uploads happen in the
  Airflow worker tasks, not in the processing containers.
- Keep the workspace outside the Git checkout so bundle refreshes and cleanup
  cannot remove run data. Provide sufficient storage for the DGM1 source TIFFs
  the temporary reprojected Float32 grid (four bytes per pixel), and generated terrain.
- Workers need network access to S3, the HTTPS sources in `dgm1.meta4`, and
  the reference Metalinks in `DGM1_REFERENCE_METALINKS`.
  Output buckets must already exist. Use dedicated output buckets: each run
  replaces their contents and deletes objects that are not part of its output
  (see [Publication to the output buckets](#publication-to-the-output-buckets)).

## Environment variables

Set these in the Airflow processes that parse and execute the DAGs. The bundle
does not load a `.env` file itself. Configuration values are read when modules
are imported; restart the affected processes after changing their environment.

### Shared configuration

| Variable | Default / requirement | Purpose |
|---|---|---|
| `AIRFLOW_CONN_DET_RG_S3` | Required unless the `det_rg_s3` connection is configured in Airflow or a secrets backend | Airflow connection of type `aws` used by both DAGs. Contains S3 credentials, region, and any custom endpoint. |
| `CITYJSON_WORK_DIR` | `/opt/airflow/data/cityjson-to-3d-tiles` | Absolute shared workspace path; configure it explicitly for your deployment. Runs write under `jobs/<run-id>/`. |
| `DOCKER_HOST` | `unix://var/run/docker.sock` | Docker daemon endpoint used by processing tasks. |

Example environment values (replace the paths, endpoint, and credentials):

```bash
export CITYJSON_WORK_DIR=/srv/regensburg/workdir
export DOCKER_HOST=unix:///var/run/docker.sock
export AIRFLOW_CONN_DET_RG_S3='{"conn_type":"aws","login":"your-access-key","password":"your-secret-key","extra":{"endpoint_url":"https://your-s3-host","region_name":"eu-central-1","config_kwargs":{"s3":{"addressing_style":"path"}}}}'
export DET_ALLOWED_BUCKETS=regensburg-input,regensburg-tiles,regensburg-citygml,regensburg-terrain
```

Keep the connection JSON on one line. Both DAGs explicitly request `det_rg_s3`
and fail if it is missing or has the wrong connection type. Supply credentials
appropriate to your S3 service through that connection or its configured AWS
authentication mechanism.

### Security limits

The input archive is untrusted and extracted defensively; run-supplied bucket
parameters are validated against `DET_ALLOWED_BUCKETS` before a bucket is read
or written, so a run cannot target other buckets reachable with the
`det_rg_s3` credentials.

| Variable | Default | Purpose |
|---|---|---|
| `DET_ALLOWED_BUCKETS` | _(unset = `det-rg-upload,det-rg-gml,det-rg-json,det-rg-main,det-rg-terrain`)_ | Comma-separated allowlist of the buckets a run may read from or publish to. Every bucket parameter (`bucket`, `tiles_output_bucket`, `gml_output_bucket`, `terrain_output_bucket`) must be on this list; other buckets are rejected before any S3 access. When unset or empty, only the project's standard buckets above are allowed. Set it to your deployment's input and output buckets. There is no wildcard. |
| `MAX_ZIP_ENTRIES` | `50000` | Maximum number of entries in the input ZIP. |
| `MAX_ZIP_TOTAL_BYTES` | `21474836480` (20 GiB) | Maximum total uncompressed size of the input ZIP. |
| `MAX_ZIP_RATIO` | `1000` | Maximum per-entry compression ratio (guards against decompression bombs). |

Bucket names must match `^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`. Archive entries
that escape the extraction directory or are symlinks are rejected.

### Enrichment resource limits

The CityJSON enrichment task processes untrusted input. The enrichment tool
skips files that exceed its own per-file limits (file size, nesting depth,
CityObject, vertex and per-ring vertex counts) or contain invalid CityJSON,
and the task runs it with `STRICT=1`, so a run fails instead of publishing a
partial dataset when any file is skipped. The following settings bound the
whole enrichment container:

| Variable | Default | Purpose |
|---|---|---|
| `ENRICH_EXECUTION_TIMEOUT_MINUTES` | `120` | Airflow `execution_timeout` of `enrich_cityjson`. On timeout the container is stopped and the task fails. |
| `ENRICH_MEM_LIMIT` | `4g` | Docker memory limit of the enrichment container. |
| `ENRICH_MAX_OLD_SPACE_MB` | `3072` | Node.js heap limit (`--max-old-space-size`); keep it below `ENRICH_MEM_LIMIT`. |

Raise these values together for considerably larger datasets. Enriched files
keep their subdirectory below the converted CityJSON directory; the CityGML
and 3D Tiles converters read their input directories recursively.

### CityJSON to 3D Tiles options

These optional values are forwarded to the converter container.

| Variable | Default | Purpose |
|---|---|---|
| `CITYJSON_APPEARANCE` | `rgbTexture` | Converter appearance mode. |
| `CITYJSON_THREAD_COUNT` | `4` | Converter thread count. |
| `CITYJSON_HAS_ALPHA_ENABLED` | `true` | Enable alpha handling. |
| `CITYJSON_SIMPLIFY_ADDRESSES` | `false` | Enable address simplification. |
| `CITYJSON_SEMANTIC_SURFACE_COLORS` | `{"RoofSurface":"#e30613"}` | JSON mapping of semantic surface types to colors. |
| `CITYJSON_SHOW_STACK_TRACE` | `false` | Include converter stack traces. |

### DGM1 terrain options

| Variable | Default | Purpose |
|---|---|---|
| `DGM1_META4_PATH` | `dgm1.meta4` in this bundle | Optional override for the source Metalink. Use an absolute path readable by the worker. The current pipeline expects 368 unique source TIFFs. |
| `DGM1_REFERENCE_METALINKS` | `https://geodaten.bayern.de/odd/a/dgm/dgm1/meta/metalink/09362000.meta4,https://geodaten.bayern.de/odd/a/dgm/dgm1/meta/metalink/09375.meta4,https://geodaten.bayern.de/odd/a/dgm/dgm1/meta/metalink/09273.meta4` | Comma-separated HTTPS Metalinks of the data provider that publish the size and SHA-256 of each DGM1 tile (city and district of Regensburg). Every tile in `DGM1_META4_PATH` must have a reference hash from one of them, or carry a `<hash type="sha-256">` in `DGM1_META4_PATH` itself; downloads that do not match fail the run. Set it to an empty value only when `DGM1_META4_PATH` contains a hash for every tile. |
| `DGM1_DOWNLOAD_WORKERS` | `4` | Concurrent source downloads. |
| `DGM1_TERRAIN_WORKERS` | `4` | Python terrain generation threads. Defaults to the former `DGM1_CTB_THREADS` setting if present. |
| `DGM1_UPLOAD_WORKERS` | `8` | Concurrent terrain uploads and server-side copies during publication. |

Use positive integers for concurrency settings. Leave `DGM1_META4_PATH` unset
to use the Metalink shipped with the selected bundle revision.

### Publication options

| Variable | Default | Purpose |
|---|---|---|
| `PUBLISH_WORKERS` | `8` | Concurrent uploads and server-side copies when `digital_twin_pipeline` publishes its outputs. |

### Publication to the output buckets

Consumers read the output buckets at their root (`tileset.json`, `layer.json`,
`det-rg-addresses.sqlite`, CityGML files), so each run replaces the bucket
contents in place, without ever emptying a bucket first:

1. All new objects are uploaded to the run's staging prefix
   `.det-publication/staging/<sanitized-run-id>/` in the target bucket. Live
   objects are not touched.
2. The staging prefix is listed and must contain exactly the expected object
   keys and sizes. Incomplete uploads are never promoted.
3. Staged objects are copied server-side to their live keys. Root documents
   (`tileset.json`, `layer.json`) are copied last, so a client never discovers
   a new root before the content it references.
4. Only after every output bucket of the run is promoted are objects that are
   not part of the new output deleted, including staging data.
5. `.det-publication/status.json` records the outcome per bucket: `state`
   (`published` or `failed`), the run ID, `live_content` and the last
   successful publication. Error details stay in the run's `manifest.json`.

`digital_twin_pipeline` publishes CityGML and 3D Tiles in one
`publish_outputs` task: both outputs are staged and verified before either is
promoted. If a run fails while staging or verifying, the previous outputs stay
live unchanged and the run's staging data is removed. A failure during the
short server-side copy phase can leave a bucket with a mix of new and previous
objects (`live_content: partially_replaced` or `replaced`), but never empty;
rerun the DAG to complete the replacement. Staging data left by an aborted
worker is removed by the next successful publication. Each DAG publishes from
one run at a time (`max_active_runs=1`).

Both DAGs run `gzip_outputs` before publication. This task writes compressed
copies to the run workspace and keeps the original files available for validation
and retries. Allow workspace space for the encoded output as well. Published
tiles, metadata JSON, CityGML, and the SQLite address database retain their
original S3 keys and media types and carry `Content-Encoding: gzip`. Browsers
decode these responses automatically. A byte-for-byte S3 download or bucket ZIP
export contains the stored gzip bytes. The publication status document is plain JSON.

The bucket temporarily needs room for a second copy of the output. The
`det_rg_s3` credentials need list, read, write, and delete access to the
output buckets.

## Run your first conversion

This guide runs `digital_twin_pipeline` with a CityGML ZIP and optional
building-age-zone and geothermal enrichment datasets. It produces enriched
CityGML, 3D Tiles, and an address database.

### 1. Complete the environment setup

Complete the [Airflow dependency installation](#airflow-environment-and-dependencies),
[Git bundle configuration](#git-bundle-configuration), and
[runtime prerequisites](#runtime-prerequisites) above. Configure the
[shared environment variables and S3 connection](#shared-configuration).

Check that `digital_twin_pipeline` appears in your Airflow UI without import
errors. The task workers must be able to access the shared workspace, run the
processing Docker images, and connect to your S3 service using `det_rg_s3`.

### 2. Prepare the S3 buckets

Create or choose three separate buckets. The examples below use:

| Example bucket | Purpose |
|---|---|
| `regensburg-input` | Source CityGML ZIP and optional enrichment GeoPackages. |
| `regensburg-tiles` | Generated 3D Tiles and address database. |
| `regensburg-citygml` | Enriched CityGML files. |

All buckets must already exist before you trigger the run. The `det_rg_s3`
connection needs permission to read the input objects and to list, read,
upload, and delete objects in the output buckets. Use dedicated output
buckets, distinct from the input bucket and from each other: a run replaces
their contents and deletes objects that are not part of its output. Runs that
reuse one bucket for several roles are rejected.

List all of them in `DET_ALLOWED_BUCKETS` (see [Security limits](#security-limits)),
for example `regensburg-input,regensburg-tiles,regensburg-citygml`. Runs that
name a bucket outside this list fail before accessing S3.

### 3. Upload the input files

Using your S3 client or your storage service's web interface, upload these
files to the root of the input bucket:

| Filename / object key | Contents | Required? |
|---|---|---|
| `lod2.zip` | ZIP archive containing the source CityGML files. | Yes |
| `age_zones.gpkg` | Building-age-zone (Baualtersklassen) GeoPackage for enrichment. | No |
| `geothermal.gpkg` | Geothermal GeoPackage for enrichment. | No |

Keep the optional GeoPackages as separate objects alongside the ZIP. The
main input must contain CityGML; a LoD2 GeoPackage cannot replace `lod2.zip`.
Note the source coordinate reference system so you can set `source_crs`
correctly in the next step.

### 4. Configure the conversion

Open `digital_twin_pipeline` in the Airflow UI and open its trigger form.
Use the following table to fill in the parameters. The same parameter names
can also be supplied when triggering through the Airflow API.

| Parameter | Required / default | Description |
|---|---|---|
| `bucket` | Required | S3 bucket containing the CityGML ZIP and any optional enrichment GeoPackages, for example `regensburg-input`. |
| `key` | Required | S3 object key of the ZIP archive containing the source CityGML files, for example `lod2.zip`. The main input must be a CityGML ZIP; a GeoPackage is not supported here. |
| `tiles_output_bucket` | Required | Dedicated S3 bucket for the generated 3D Tiles and address database (`det-rg-addresses.sqlite`), for example `regensburg-tiles`. Existing contents are replaced once the CityGML and 3D Tiles outputs are completely staged. |
| `gml_output_bucket` | Required | Dedicated S3 bucket for the enriched CityGML files, for example `regensburg-citygml`. Existing contents are replaced once the CityGML and 3D Tiles outputs are completely staged. |
| `source_crs` | Optional; PROJ string below | Source coordinate reference system passed to the 3D Tiles converter and used as a fallback during enrichment. The default uses UTM zone 32 with the GRS80 ellipsoid. Set this to match the coordinates in your source data. |
| `municipality_key` | Optional; `"09362000"` | Municipality identifier used to restrict the enrichment dataset to one city. The default selects Regensburg. Supply it as a string to preserve the leading zero. |
| `age_zones_key` | Optional; `null` | S3 object key of the building-age-zone (Baualtersklassen) GeoPackage in `bucket`, for example `age_zones.gpkg`. Supplies building-age-zone data for enrichment. Omit it or use `null` to run without this optional dataset. |
| `geothermal_key` | Optional; `null` | S3 object key of the geothermal GeoPackage in `bucket`, for example `geothermal.gpkg`. Supplies geothermal data for enrichment. Omit it or use `null` to run without this optional dataset. |
| `skip_cleanup` | Optional; `false` | Set to `true` to keep downloaded inputs and generated artifacts in the run workspace after successful uploads, for example when inspecting a run. |

The default `source_crs` value is:

```text
+proj=utm +zone=32 +ellps=GRS80 +towgs84=0,0,0,0,0,0,0 +units=m +no_defs +type=crs
```

Object keys are paths within `bucket`, not local paths or full `s3://` URLs.
For files uploaded at the bucket root, the key equals the filename:
`key` is `lod2.zip`, `age_zones_key` is `age_zones.gpkg`, and
`geothermal_key` is `geothermal.gpkg`.
If the files are under a prefix, include it, for example
`enrichment/age_zones.gpkg`.

Example trigger configuration with both optional enrichment datasets:

```json
{
  "bucket": "regensburg-input",
  "key": "lod2.zip",
  "tiles_output_bucket": "regensburg-tiles",
  "gml_output_bucket": "regensburg-citygml",
  "source_crs": "+proj=utm +zone=32 +ellps=GRS80 +towgs84=0,0,0,0,0,0,0 +units=m +no_defs +type=crs",
  "municipality_key": "09362000",
  "age_zones_key": "age_zones.gpkg",
  "geothermal_key": "geothermal.gpkg",
  "skip_cleanup": false
}
```

Replace the example bucket names with your existing S3 buckets. If you did
not upload an optional GeoPackage, leave its key unset or use `null` instead
of the example filename. Check that `source_crs` matches your CityGML data
and that `municipality_key` selects the intended municipality.

To inspect intermediate files after this first run, set `skip_cleanup` to
`true`; the default `false` removes them after successful uploads.

### 5. Trigger the conversion and follow its progress

Ensure the DAG is unpaused, submit the trigger form, and open the new run
in Airflow. Follow the task states as the pipeline downloads and extracts
the inputs, converts CityGML to CityJSON, and enriches the buildings. It then
generates and uploads the 3D Tiles, address database, and enriched CityGML.

Wait for the run to finish successfully. If a task fails, open that task's
logs to see the error. A successful conversion task alone does not confirm
that the outputs were published: also check `publish_outputs`.

### 6. Find the outputs and inspect run artifacts

Using the example bucket names, the outputs are:

| Location | Result |
|---|---|
| `s3://regensburg-tiles/` | Generated 3D Tiles files. |
| `s3://regensburg-tiles/det-rg-addresses.sqlite` | Address database. |
| `s3://regensburg-citygml/` | Enriched CityGML files. |

Generated folder structures are preserved within each output bucket; outputs
are not placed under a separate prefix for each run. A later conversion to
the same output buckets replaces the previous results. Each output bucket
also contains `.det-publication/status.json` describing the last publication
attempt.

The local run workspace is under
`CITYJSON_WORK_DIR/jobs/<sanitized-run-id>/`. The directory name is derived
from the Airflow run ID, with characters other than word characters and
hyphens replaced by hyphens and leading or trailing hyphens removed.
Its `manifest.json` records progress, errors, and retained artifact paths.
Successful runs remove intermediate files unless `skip_cleanup` is `true`.
Failed runs retain their workspace for troubleshooting. The manifest remains
after successful cleanup.

## DGM1 terrain trigger parameters

The separate `dgm1_terrain_pipeline` uses the configured Metalink as its
input. Supply these parameters through its Airflow trigger form or API:

| Parameter | Required / default | Description |
|---|---|---|
| `terrain_output_bucket` | Required | Dedicated S3 bucket for the validated Cesium Quantized Mesh terrain tileset, for example `regensburg-terrain`. Existing contents are replaced once the validated tileset is completely staged; `layer.json` is switched last. |
| `skip_cleanup` | Optional; `false` | Set to `true` to keep downloaded TIFFs, the VRT mosaic, generated terrain, and validation reports after successful publication. |

The terrain pipeline follows the same workspace and manifest conventions
described in [step 6](#6-find-the-outputs-and-inspect-run-artifacts).

## DGM1 attribution

The DGM1 data is provided by Bayerische Vermessungsverwaltung
(www.geodaten.bayern.de) under CC BY 4.0. The terrain pipeline embeds this
attribution in `layer.json` and preserves DHHN2016 heights without a vertical
transformation. Project code is licensed under LGPL-3.0-or-later.
