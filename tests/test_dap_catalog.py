import contextlib
import io
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import yaml

from tools.integrations import sync_dap_catalog as cli

EXAMPLES = Path(__file__).resolve().parents[1] / "configs"


def example(engine):
    return EXAMPLES / f"dap-catalog.{engine}.example.yaml"


class CatalogTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(
            os.environ,
            DAP_SOURCE_PG_PASSWORD="source-marker",
            DAP_USERNAME="user-marker",
            DAP_PASSWORD="portal-marker",
        )
        env.start()
        self.addCleanup(env.stop)

    def test_config_rejects_secrets_alternate_targets_and_system_scope(self):
        for section, key, value in [
            ("source", "password", "secret-marker"),
            ("source", "schemas", ["pg_catalog"]),
            ("source", "schemas", ["PG_TOAST"]),
            ("source", "host", "db.example.test"),
            ("dap", "url", "https://secret-marker@example.test"),
            ("dap", "url", "http://example.test"),
            ("dap", "url", "http://127.0.0.1/?x=y"),
        ]:
            with (
                self.subTest(section=section, key=key),
                tempfile.TemporaryDirectory() as directory,
            ):
                config = yaml.safe_load(
                    example("postgresql").read_text(encoding="utf-8")
                )
                config[section][key] = value
                path = Path(directory) / "source.yaml"
                path.write_text(yaml.safe_dump(config))
                with self.assertRaises(cli.CatalogError) as error:
                    cli.load_config(path)
                self.assertNotIn("secret-marker", str(error.exception))

    def test_identity_ignores_host_and_metadata_but_not_path(self):
        source, _, _ = cli.load_config(example("postgresql"))
        source["schemas"] = ["a.b", "a"]
        rows = [
            (
                schema,
                table,
                "table",
                "comment",
                "col",
                "text",
                True,
                1,
                None,
                False,
                None,
            )
            for schema, table in [("a.b", "c"), ("a", "b.c"), ("a", "B.C")]
        ]
        payload = cli.build_payload(source, rows)
        self.assertEqual(len({item["externalId"] for item in payload["assets"]}), 3)
        self.assertEqual(len({item["qualifiedName"] for item in payload["assets"]}), 3)
        replay = cli.build_payload({**source, "host": "unrelated"}, reversed(rows))
        self.assertEqual(replay, payload)
        self.assertNotIn("source-marker", str(payload))
        with self.assertRaisesRegex(cli.CatalogError, "missing or not visible"):
            cli.build_payload(source, rows[1:])

    def test_driver_and_http_errors_do_not_leak(self):
        source, _, _ = cli.load_config(example("postgresql"))
        with patch(
            "shared.db.postgres.connect_postgres",
            side_effect=ValueError("source-marker"),
        ):
            with self.assertRaisesRegex(cli.CatalogError, "source connect") as error:
                cli.scan_rows(source)
            self.assertNotIn("source-marker", str(error.exception))
        session = Mock()
        for status in (302, 403, 422, 503):
            session.request.return_value = Mock(
                status_code=status, text="portal-marker"
            )
            with self.assertRaisesRegex(cli.CatalogError, f"HTTP {status}") as error:
                cli.dap_request(
                    session, "POST", "https://invalid.tld", "DAP ingestion", 200
                )
            self.assertNotIn("portal-marker", str(error.exception))
            self.assertFalse(session.request.call_args.kwargs["allow_redirects"])
            session.request.return_value.json.assert_not_called()

    def test_check_rejects_non_dap_200(self):
        row = (
            "demo_sales",
            "t",
            "table",
            None,
            "id",
            "int",
            False,
            1,
            None,
            True,
            None,
        )
        with (
            patch.object(cli, "scan_rows", return_value=[row]),
            patch.object(cli.requests, "Session") as factory,
            contextlib.redirect_stdout(io.StringIO()),
            contextlib.redirect_stderr(io.StringIO()) as errors,
        ):
            session = factory.return_value.__enter__.return_value
            response = Mock(status_code=200)
            response.json.side_effect = ValueError("portal-marker")
            session.request.side_effect = [Mock(status_code=200), response]
            self.assertEqual(
                cli.main(["--config", str(example("postgresql")), "check"]), 1
            )
            self.assertIn("no matching authenticated user", errors.getvalue())
            self.assertNotIn("portal-marker", errors.getvalue())

    def test_cli_check_preview_sync(self):
        row = (
            "demo_sales",
            "t",
            "table",
            "comment",
            "id",
            "int",
            False,
            1,
            None,
            True,
            None,
        )
        for command in ("check", "preview", "sync"):
            with (
                self.subTest(command=command),
                patch.object(cli, "scan_rows", return_value=[row]),
                patch.object(cli.requests, "Session") as factory,
                contextlib.redirect_stdout(io.StringIO()) as out,
            ):
                session = factory.return_value.__enter__.return_value
                response = Mock(status_code=200 if command != "sync" else 201)
                response.json.return_value = {
                    "contractVersion": "1.0",
                    "dryRun": command == "preview",
                    "summary": {
                        "create": 1,
                        "update": 0,
                        "unchanged": 0,
                        "invalid": 0,
                        "conflict": 0,
                        "failed": 0,
                        "deleteCandidate": 0,
                    },
                }
                if command == "check":
                    response.json.return_value = {"data": {"user": "user-marker"}}
                session.request.side_effect = [Mock(status_code=200), response]
                self.assertEqual(
                    cli.main(["--config", str(example("postgresql")), command]), 0
                )
                call = session.request.call_args
                self.assertFalse(session.trust_env)
                if command == "check":
                    self.assertEqual(
                        call.args, ("GET", "http://127.0.0.1:15094/api/auth/me")
                    )
                else:
                    self.assertTrue(call.args[1].endswith(cli.INGEST_PATH))
                    self.assertEqual(
                        call.kwargs["params"],
                        {"dryRun": str(command == "preview").lower()},
                    )
                    self.assertNotIn("authoritative", call.kwargs["json"])
                self.assertNotIn("marker", out.getvalue())


@unittest.skipUnless(
    os.getenv("TEST_DAP_CATALOG_FIXTURES") == "1", "requires disposable Docker sources"
)
class DisposableCatalogTests(unittest.TestCase):
    def payload(self, engine):
        with patch.dict(os.environ, DAP_USERNAME="unused", DAP_PASSWORD="unused"):
            source, _, _ = cli.load_config(example(engine))
        return source, cli.build_payload(source, cli.scan_rows(source))["assets"]

    def test_postgresql_catalog_without_table_select(self):
        from shared.db.postgres import connect_postgres

        with patch.dict(
            os.environ, PGHOSTADDR="127.0.0.2", PGCLIENTENCODING="SQL_ASCII"
        ):
            source, assets = self.payload("postgresql")
            self.assertEqual(
                cli.build_payload(
                    source, cli.scan_rows({**source, "host": "localhost"})
                )["assets"],
                assets,
            )
        self.assertEqual(
            [a["name"] for a in assets], ["demo_pg_daily", "demo_pg_orders"]
        )
        self.assertEqual(
            [a["assetType"] for a in assets], ["view", "partitioned_table"]
        )
        columns = {f["name"]: f for f in assets[1]["fields"]}
        self.assertTrue(columns["order_day"]["partitionKey"])
        self.assertTrue(columns["order_day"]["primaryKey"])
        self.assertFalse(columns["currency"]["primaryKey"])  # INCLUDE is not a key
        self.assertEqual(columns["net_amount"]["dataType"], "numeric(12,2)")
        self.assertEqual(
            columns["net_amount"]["description"], "折扣后未税金额，不含运费"
        )
        with connect_postgres(source, sslmode="disable") as conn:
            self.assertFalse(
                conn.execute(
                    "SELECT has_table_privilege('demo_sales.demo_pg_orders', 'SELECT')"
                ).fetchone()[0]
            )
        hidden = {**source, "schemas": ["demo_sales", "demo_private"]}
        with self.assertRaisesRegex(cli.CatalogError, "missing or not visible"):
            cli.build_payload(hidden, cli.scan_rows(hidden))

    def test_mysql_catalog_with_references_only(self):
        import pymysql

        source, assets = self.payload("mysql")
        self.assertEqual(
            [a["name"] for a in assets], ["demo_my_channels", "demo_my_refunds"]
        )
        self.assertFalse(
            assets[0]["fields"][0]["primaryKey"]
        )  # UNIQUE NOT NULL isn't a PK
        columns = {field["name"]: field for field in assets[1]["fields"]}
        self.assertEqual(columns["refund_id"]["dataType"], "bigint unsigned")
        self.assertTrue(columns["refund_id"]["primaryKey"])
        self.assertTrue(columns["order_id"]["primaryKey"])
        self.assertEqual(
            columns["refund_amount"]["description"], "商品退款未税金额，不含运费"
        )
        with (
            pymysql.connect(
                host=source["host"],
                port=source["port"],
                user=source["user"],
                password=cli.required_env(source["password_env"]),
            ) as conn,
            conn.cursor() as cursor,
        ):
            with self.assertRaises(pymysql.OperationalError) as denied:
                cursor.execute(
                    "EXPLAIN SELECT refund_id FROM demo_retail.demo_my_refunds"
                )
            self.assertEqual(denied.exception.args[0], 1142)
            cursor.execute("SHOW DATABASES LIKE 'demo_private'")
            self.assertIsNone(cursor.fetchone())

    def test_mysql_rejects_column_only_grant_instead_of_reporting_partial_fields(self):
        import pymysql

        source, _ = self.payload("mysql")
        partial = {**source, "user": "demo_partial"}
        with (
            pymysql.connect(
                host=source["host"],
                port=source["port"],
                database=source["database"],
                user=partial["user"],
                password=cli.required_env(source["password_env"]),
            ) as conn,
            conn.cursor() as cursor,
        ):
            cursor.execute(
                "SELECT COLUMN_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA='demo_retail' AND TABLE_NAME='demo_my_refunds'"
            )
            self.assertEqual(cursor.fetchall(), (("refund_id",),))
        with self.assertRaisesRegex(
            cli.CatalogError, "schema-wide REFERENCES grant required"
        ):
            cli.build_payload(partial, cli.scan_rows(partial))
