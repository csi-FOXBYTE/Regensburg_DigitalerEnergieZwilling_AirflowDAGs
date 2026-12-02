import importlib
import os
import sys
import unittest
from datetime import timedelta
from unittest import mock


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "dags"))

from pipeline import s3_connection
from pipeline.tasks import download, enrich_cityjson, extract_zip
from pipeline.tasks.enrich_cityjson import make_enrich_cityjson_task
from digital_twin_pipeline import dag as digital_twin_dag


class EnrichmentPipelineTest(unittest.TestCase):
    def test_digital_twin_cleanup_can_be_skipped(self):
        self.assertFalse(digital_twin_dag.params.get("skip_cleanup"))
        cleanup_task = digital_twin_dag.get_task("cleanup")
        self.assertTrue(cleanup_task.op_kwargs["honor_skip_cleanup"])

    def test_outputs_are_published_together_after_both_conversions(self):
        publish_task = digital_twin_dag.get_task("publish_outputs")

        self.assertEqual(
            digital_twin_dag.get_task("gzip_outputs").upstream_task_ids,
            {"generate_tiles", "convert_cityjson_to_citygml"},
        )
        self.assertEqual(publish_task.upstream_task_ids, {"gzip_outputs"})
        self.assertEqual(publish_task.downstream_task_ids, {"cleanup"})
        outputs = publish_task.op_kwargs["outputs"]
        self.assertEqual(
            [output["bucket_param"] for output in outputs],
            ["gml_output_bucket", "tiles_output_bucket"],
        )
        self.assertEqual(list(outputs[1]["entry_keys"]), ["tileset.json"])
        self.assertEqual(
            list(publish_task.op_kwargs["exclusive_bucket_params"]), ["bucket"]
        )
        self.assertEqual(digital_twin_dag.max_active_runs, 1)
        for removed in ("clear_tiles_bucket", "clear_gml_bucket", "upload_tiles"):
            self.assertFalse(digital_twin_dag.has_task(removed))

    def test_digital_twin_s3_tasks_use_the_dag_connection(self):
        s3_task_ids = {
            "download_file_task",
            "download_gpkg_task",
            "publish_outputs",
        }

        for task_id in s3_task_ids:
            task = digital_twin_dag.get_task(task_id)
            self.assertEqual(task.op_kwargs["aws_conn_id"], "det_rg_s3")

    def test_s3_connection_lookup_is_explicit_and_fail_closed(self):
        connection = mock.Mock(conn_type="aws")
        hook = mock.Mock()
        with (
            mock.patch.object(
                s3_connection.BaseHook,
                "get_connection",
                return_value=connection,
            ) as get_connection,
            mock.patch.object(
                s3_connection,
                "S3Hook",
                return_value=hook,
            ) as s3_hook,
        ):
            result = s3_connection.get_s3_hook("det_rg_s3")

        self.assertIs(result, hook)
        get_connection.assert_called_once_with("det_rg_s3")
        s3_hook.assert_called_once_with(aws_conn_id="det_rg_s3")

        with mock.patch.object(
            s3_connection.BaseHook,
            "get_connection",
            side_effect=RuntimeError("connection missing"),
        ):
            with self.assertRaisesRegex(RuntimeError, "connection missing"):
                s3_connection.get_s3_hook("det_rg_s3")

    def test_enrichment_uses_pipeline_parameters(self):
        task = make_enrich_cityjson_task(
            "json",
            "enriched_json",
            "address_db",
            with_age_zones=True,
            with_geothermal=True,
        )

        self.assertEqual(digital_twin_dag.params.get("municipality_key"), "09362000")
        self.assertEqual(
            task.environment["MUNICIPALITY_KEY"],
            "{{ params.municipality_key }}",
        )
        self.assertEqual(
            task.environment["AGE_ZONES_FILE"],
            "{{ '/work/gpkg/age_zones.gpkg' if params.get('age_zones_key') else '' }}",
        )
        self.assertEqual(
            task.environment["GEOTHERMAL_FILE"],
            "{{ '/work/gpkg/geothermal.gpkg' if params.get('geothermal_key') else '' }}",
        )

    def test_enrichment_fails_on_partial_batches_and_is_resource_bounded(self):
        task = digital_twin_dag.get_task("enrich_cityjson")

        self.assertEqual(type(task).__name__, "EnrichDockerOperator")
        self.assertEqual(task.environment["STRICT"], "1")
        self.assertEqual(task.execution_timeout, timedelta(minutes=120))
        self.assertEqual(task.mem_limit, "4g")
        self.assertEqual(
            task.environment["NODE_OPTIONS"], "--max-old-space-size=3072"
        )

    def test_enrichment_resource_bounds_can_be_overridden(self):
        env = {
            "ENRICH_EXECUTION_TIMEOUT_MINUTES": "45",
            "ENRICH_MEM_LIMIT": "8g",
            "ENRICH_MAX_OLD_SPACE_MB": "6144",
        }
        try:
            with mock.patch.dict(os.environ, env):
                module = importlib.reload(enrich_cityjson)
                task = module.make_enrich_cityjson_task(
                    "json", "enriched_json", "address_db"
                )
        finally:
            importlib.reload(enrich_cityjson)

        self.assertEqual(task.execution_timeout, timedelta(minutes=45))
        self.assertEqual(task.mem_limit, "8g")
        self.assertEqual(
            task.environment["NODE_OPTIONS"], "--max-old-space-size=6144"
        )

    def test_enrichment_drops_optional_settings_that_rendered_empty(self):
        environment = {
            "SOURCE_CRS_FALLBACK": "",
            "AGE_ZONES_FILE": "",
            "GEOTHERMAL_FILE": "/work/gpkg/geothermal.gpkg",
            "MUNICIPALITY_KEY": "",
            "STRICT": "1",
        }

        self.assertEqual(
            enrich_cityjson.drop_empty_optional_env(environment),
            {
                "GEOTHERMAL_FILE": "/work/gpkg/geothermal.gpkg",
                "MUNICIPALITY_KEY": "",
                "STRICT": "1",
            },
        )

    def test_enrichment_execute_applies_the_filter_and_records_timeouts(self):
        from airflow.exceptions import AirflowTaskTimeout

        task = make_enrich_cityjson_task(
            "json", "enriched_json", "address_db", with_age_zones=True
        )
        task.environment = {**task.environment, "AGE_ZONES_FILE": ""}
        with (
            mock.patch.object(
                enrich_cityjson.JobDockerOperator, "execute", return_value=None
            ) as execute,
        ):
            task.execute({"run_id": "manual__test"})
        execute.assert_called_once()
        self.assertNotIn("AGE_ZONES_FILE", task.environment)

        with (
            mock.patch.object(
                enrich_cityjson.JobDockerOperator,
                "execute",
                side_effect=AirflowTaskTimeout("Timeout"),
            ),
            mock.patch.object(enrich_cityjson, "get_job_dir", return_value="/work/job"),
            mock.patch.object(enrich_cityjson.mf, "update_step") as update_step,
        ):
            with self.assertRaises(AirflowTaskTimeout):
                task.execute({"run_id": "manual__test"})
        update_step.assert_called_once_with(
            "/work/job",
            "enrich_cityjson",
            "failed",
            error="AirflowTaskTimeout: Timeout",
        )

    def test_download_gpkg_fetches_age_zones_and_geothermal_data(self):
        params = {
            "bucket": "det-rg-upload",
            "age_zones_key": "reference/Baualtersklassen.gpkg",
            "geothermal_key": "reference/Geothermie.gpkg",
        }

        with (
            mock.patch.object(download, "get_job_dir", return_value="/work/job"),
            mock.patch.object(download, "download_from_s3") as download_from_s3,
            mock.patch.object(download.mf, "update_step") as update_step,
        ):
            download._download_gpkg_callable(
                params,
                "manual__test",
                "download_gpkg_task",
                "det_rg_s3",
            )

        self.assertEqual(
            download_from_s3.call_args_list,
            [
                mock.call(
                    "det-rg-upload",
                    "reference/Baualtersklassen.gpkg",
                    "/work/job/gpkg/age_zones.gpkg",
                    "det_rg_s3",
                ),
                mock.call(
                    "det-rg-upload",
                    "reference/Geothermie.gpkg",
                    "/work/job/gpkg/geothermal.gpkg",
                    "det_rg_s3",
                ),
            ],
        )
        self.assertEqual(
            update_step.call_args_list,
            [
                mock.call("/work/job", "download_gpkg_task", "running"),
                mock.call("/work/job", "download_gpkg_task", "success"),
            ],
        )

    def test_main_download_does_not_use_s3_key_as_local_path(self):
        with (
            mock.patch.object(download, "get_job_dir", return_value="/work/job"),
            mock.patch.object(download, "download_from_s3") as download_from_s3,
            mock.patch.object(download.mf, "update_step"),
        ):
            download._download_callable(
                {"bucket": "det-rg-upload", "key": "../../outside.zip"},
                "manual__test",
                "download_file_task",
                "det_rg_s3",
            )

        download_from_s3.assert_called_once_with(
            "det-rg-upload",
            "../../outside.zip",
            "/work/job/zip/input.zip",
            "det_rg_s3",
        )

    def test_extraction_does_not_use_s3_key_as_local_path(self):
        with (
            mock.patch.object(extract_zip, "get_job_dir", return_value="/work/job"),
            mock.patch.object(extract_zip.os.path, "isfile", return_value=True) as isfile,
            mock.patch.object(extract_zip.zipfile, "ZipFile") as zip_file,
            mock.patch.object(extract_zip.mf, "update_step"),
        ):
            archive = zip_file.return_value.__enter__.return_value
            archive.infolist.return_value = [extract_zip.zipfile.ZipInfo("ok.json")]
            extract_zip._extract_zip_callable(
                {"key": "../../outside.zip"},
                "manual__test",
                "extract_zip",
            )

        isfile.assert_called_once_with("/work/job/zip/input.zip")
        zip_file.assert_called_once_with("/work/job/zip/input.zip", "r")
        zip_file.return_value.__enter__.return_value.extractall.assert_called_once_with(
            "/work/job/gml_in"
        )

    def test_safe_extract_rejects_path_traversal(self):
        info = extract_zip.zipfile.ZipInfo("../../../etc/evil")
        archive = mock.Mock()
        archive.infolist.return_value = [info]
        with self.assertRaises(ValueError):
            extract_zip._safe_extract(archive, "/work/job/gml_in")
        archive.extractall.assert_not_called()

    def test_safe_extract_rejects_symlink_entry(self):
        info = extract_zip.zipfile.ZipInfo("link")
        info.external_attr = 0o120777 << 16  # S_IFLNK
        archive = mock.Mock()
        archive.infolist.return_value = [info]
        with self.assertRaises(ValueError):
            extract_zip._safe_extract(archive, "/work/job/gml_in")
        archive.extractall.assert_not_called()

    def test_safe_extract_rejects_decompression_bomb(self):
        info = extract_zip.zipfile.ZipInfo("bomb.gml")
        info.compress_size = 1_000
        info.file_size = 10_000_000_000  # ratio far above MAX_ZIP_RATIO
        archive = mock.Mock()
        archive.infolist.return_value = [info]
        with self.assertRaises(ValueError):
            extract_zip._safe_extract(archive, "/work/job/gml_in")
        archive.extractall.assert_not_called()

    def test_download_gpkg_is_skipped_without_optional_keys(self):
        with (
            mock.patch.object(download, "get_job_dir", return_value="/work/job"),
            mock.patch.object(download, "download_from_s3") as download_from_s3,
            mock.patch.object(download.mf, "update_step") as update_step,
        ):
            download._download_gpkg_callable(
                {"bucket": "det-rg-upload"},
                "manual__test",
                "download_gpkg_task",
                "det_rg_s3",
            )

        download_from_s3.assert_not_called()
        update_step.assert_called_once_with(
            "/work/job",
            "download_gpkg_task",
            "skipped",
        )


class BucketValidationTest(unittest.TestCase):
    def test_accepts_allowlisted_bucket(self):
        from pipeline.config import validate_bucket

        self.assertEqual(validate_bucket("det-rg-upload"), "det-rg-upload")

    def test_rejects_invalid_bucket_name(self):
        from pipeline.config import validate_bucket

        for bad in ["", "A", "UPPER", "has space", "s3://x", "../evil", None]:
            with self.assertRaises(ValueError):
                validate_bucket(bad)

    def test_enforces_allowlist_when_set(self):
        from pipeline import config

        with mock.patch.object(config, "ALLOWED_BUCKETS", frozenset({"allowed-bucket"})):
            self.assertEqual(config.validate_bucket("allowed-bucket"), "allowed-bucket")
            with self.assertRaises(ValueError):
                config.validate_bucket("other-bucket")
            with self.assertRaises(ValueError):
                config.validate_bucket("det-rg-upload")

    def test_unset_allowlist_falls_back_to_project_buckets(self):
        from pipeline import config

        for unset in (None, "", " , "):
            self.assertEqual(
                config._parse_allowed_buckets(unset),
                config.DEFAULT_ALLOWED_BUCKETS,
            )
        self.assertEqual(
            config._parse_allowed_buckets(" a-bucket ,b-bucket,"),
            frozenset({"a-bucket", "b-bucket"}),
        )
        with mock.patch.object(config, "ALLOWED_BUCKETS", config.DEFAULT_ALLOWED_BUCKETS):
            with self.assertRaisesRegex(ValueError, "not in the allowlist"):
                config.validate_bucket("any-reachable-bucket")

    def test_download_rejects_non_allowlisted_bucket_before_s3_access(self):
        with (
            mock.patch.object(download, "get_job_dir", return_value="/work/job"),
            mock.patch.object(download, "download_from_s3") as download_from_s3,
            mock.patch.object(download.mf, "update_step"),
        ):
            with self.assertRaisesRegex(ValueError, "not in the allowlist"):
                download._download_callable(
                    {"bucket": "foreign-bucket", "key": "lod2.zip"},
                    "manual__test",
                    "download_file_task",
                    "det_rg_s3",
                )
            with self.assertRaisesRegex(ValueError, "not in the allowlist"):
                download._download_gpkg_callable(
                    {"bucket": "foreign-bucket", "age_zones_key": "a.gpkg"},
                    "manual__test",
                    "download_gpkg_task",
                    "det_rg_s3",
                )
        download_from_s3.assert_not_called()

    def test_distinct_bucket_roles(self):
        from pipeline import config

        config.validate_distinct_buckets({"input": "a-bucket", "tiles": "b-bucket"})
        with self.assertRaisesRegex(ValueError, "dedicated buckets"):
            config.validate_distinct_buckets({"input": "a-bucket", "tiles": "a-bucket"})


if __name__ == "__main__":
    unittest.main()
