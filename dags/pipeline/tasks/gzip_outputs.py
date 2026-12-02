"""Prepare HTTP gzip representations of generated files for S3 publication."""

import gzip
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from airflow.providers.standard.operators.python import PythonOperator

from pipeline import manifest as mf
from pipeline.config import get_job_dir
from pipeline.publication import GZIP_DIR


def _gzip_directory(source_dir: Path, target_dir: Path, temporary: Path):
    if not source_dir.is_dir():
        raise FileNotFoundError(f"Missing output directory: {source_dir}")
    for source in source_dir.rglob("*"):
        if not source.is_file():
            continue
        target = target_dir / source.relative_to(source_dir)
        target.parent.mkdir(parents=True, exist_ok=True)
        with (
            source.open("rb") as src,
            temporary.open("wb") as dst,
            gzip.GzipFile(filename="", fileobj=dst, mode="wb", compresslevel=6, mtime=0) as encoded,
        ):
            shutil.copyfileobj(src, encoded, length=1024 * 1024)
        temporary.replace(target)


def _gzip_outputs_callable(directories, run_id, task_id):
    job_dir = Path(get_job_dir(run_id))
    mf.update_step(str(job_dir), task_id, "running")
    try:
        # Retry from the original files. The temporary file lives outside the
        # output tree, so partial streams never appear under publication keys.
        with TemporaryDirectory(dir=job_dir) as scratch:
            temporary = Path(scratch) / "encoded"
            for directory in directories:
                _gzip_directory(job_dir / directory, job_dir / GZIP_DIR / directory, temporary)
        mf.update_step(str(job_dir), task_id, "success")
    except Exception as error:
        mf.update_step(str(job_dir), task_id, "failed", error=str(error))
        raise


def make_gzip_outputs_task(directories: list[str]) -> PythonOperator:
    return PythonOperator(
        task_id="gzip_outputs",
        python_callable=_gzip_outputs_callable,
        op_kwargs={"directories": directories, "task_id": "gzip_outputs"},
    )
