"""Scan an explicit database catalog scope and submit DAP Asset Contract v1.0."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from contextlib import closing
from pathlib import Path
from urllib.parse import urlsplit

import requests
import yaml

from shared.config.env import required_env
from tools.integrations.dap_catalog_sql import MYSQL, POSTGRES

LOCAL = {"localhost", "127.0.0.1", "::1"}
TIMEOUT = (5, 30)
ACTIONS = ("create", "update", "unchanged")
INGEST_PATH = "/api/metadata/assets/ingestions"


class CatalogError(RuntimeError):
    """Messages safe to display to the operator without driver/HTTP details."""


def _section(value, allowed, label):
    if not isinstance(value, dict) or value.keys() - set(allowed.split()):
        raise CatalogError(f"config: invalid or unexpected keys in {label}")
    return value


def _text(section, key):
    value = section.get(key)
    if not isinstance(value, str) or not value.strip() or value != value.strip():
        raise CatalogError(
            f"config: {key} must be a non-empty string without surrounding whitespace"
        )
    return value


def _credential(section, key):
    name = _text(section, key)
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise CatalogError(f"config: {key} must name an environment variable")
    try:
        return required_env(name)
    except RuntimeError:
        raise CatalogError(
            f"config: set the environment variable referenced by {key}"
        ) from None


def load_config(path):
    try:
        raw = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError, yaml.YAMLError, RecursionError):
        raise CatalogError("config: cannot read YAML") from None
    root = _section(raw, "source dap", "root")
    source = _section(
        root.get("source"),
        "type name namespace instance host port database user password_env schemas tls ca_file",
        "source",
    )
    dap = _section(root.get("dap"), "url username_env password_env", "dap")
    engine = _text(source, "type")
    if engine not in {"postgresql", "mysql"}:
        raise CatalogError("config: source.type must be postgresql or mysql")
    for key in ("name", "database", "user", "host"):
        _text(source, key)
    for key in ("namespace", "instance", "ca_file"):
        if key in source:
            _text(source, key)
    host = source["host"]
    if not re.fullmatch(r"[A-Za-z0-9_.:-]+", host):
        raise CatalogError(
            "config: source.host must be a single TCP hostname or address"
        )
    port = source.get("port", 5432 if engine == "postgresql" else 3306)
    if type(port) is not int or not 1 <= port <= 65535:
        raise CatalogError("config: source.port must be an integer in 1..65535")
    tls = source.get("tls", True)
    if type(tls) is not bool or (
        not tls and (host not in LOCAL or "ca_file" in source)
    ):
        raise CatalogError(
            "config: source.tls can be disabled only on loopback and without ca_file"
        )
    schemas = source.get("schemas")
    if (
        not isinstance(schemas, list)
        or not schemas
        or any(
            not isinstance(s, str) or not s.strip() or s != s.strip() for s in schemas
        )
        or len(set(schemas)) != len(schemas)
    ):
        raise CatalogError(
            "config: source.schemas must list distinct, non-empty schema names"
        )
    system_schemas = {"information_schema"}
    if engine == "mysql":
        system_schemas.update({"performance_schema", "sys", "mysql"})
    if any(
        s.lower() in system_schemas
        or (engine == "postgresql" and s.lower().startswith("pg_"))
        for s in schemas
    ):
        raise CatalogError("config: system schemas cannot be scanned")
    if engine == "mysql" and schemas != [source["database"]]:
        raise CatalogError(
            "config: for MySQL, source.schemas must contain only source.database"
        )
    try:
        url = urlsplit(_text(dap, "url"))
        port_valid = url.port is None or url.port > 0
        valid = (
            port_valid
            and url.hostname
            and url.username is None
            and url.password is None
            and url.path in {"", "/"}
            and not url.query
            and not url.fragment
            and (
                url.scheme == "https"
                or (url.scheme == "http" and url.hostname in LOCAL)
            )
        )
    except ValueError:
        valid = False
    if not valid:
        raise CatalogError(
            "config: dap.url must be an HTTPS origin (HTTP only on loopback), without credentials"
        )
    _credential(source, "password_env")
    return (
        {**source, "port": port, "tls": tls},
        f"{url.scheme}://{url.netloc}",
        (
            _credential(dap, "username_env"),
            _credential(dap, "password_env"),
        ),
    )


def scan_rows(source):
    """No caller SQL, implicit discovery or fallback to another schema."""
    postgres = source["type"] == "postgresql"
    # Driver failures may contain host/user/DSN or even raw configuration.
    try:
        if postgres:
            from shared.db.postgres import connect_postgres

            profile, hostaddr = source, ""
            if not source["tls"]:
                hostaddr = source["host"]
                if hostaddr == "localhost":
                    # Pin both candidates; do not resolve another address via libpq defaults.
                    profile = {**source, "host": "localhost,localhost"}
                    hostaddr = "127.0.0.1,::1"
            conn = connect_postgres(
                profile,
                connect_timeout=TIMEOUT[0],
                options="-c default_transaction_read_only=on -c statement_timeout=30000 -c search_path=pg_catalog",
                gssencmode="disable",
                hostaddr=hostaddr,
                client_encoding="UTF8",
                sslmode="verify-full" if source["tls"] else "disable",
                **(
                    {"sslrootcert": source.get("ca_file", "system")}
                    if source["tls"]
                    else {}
                ),
            )
        else:
            import pymysql

            if pymysql.VERSION[:3] < (1, 2, 4):
                raise CatalogError(
                    "source connect: install PyMySQL >= 1.2.4 for fail-closed TLS"
                )
            conn = pymysql.connect(
                host=source["host"],
                port=source["port"],
                database=source["database"],
                user=source["user"],
                password=_credential(source, "password_env").encode("utf-8"),
                charset="utf8mb4",
                connect_timeout=TIMEOUT[0],
                read_timeout=TIMEOUT[1],
                write_timeout=TIMEOUT[1],
                ssl_disabled=not source["tls"],
                ssl_verify_cert=source["tls"],
                ssl_verify_identity=source["tls"],
                ssl_ca=source.get("ca_file"),
            )
    except CatalogError:
        raise
    except ImportError:
        raise CatalogError(
            "source connect: install requirements-dap-catalog.txt"
        ) from None
    except Exception:  # noqa: BLE001 - driver exceptions are not safe to print
        raise CatalogError(
            "source connect: check host, port, database, credentials and TLS (or connection timeout)"
        ) from None
    try:
        with closing(conn), conn.cursor() as cursor:
            if not postgres:
                cursor.execute("START TRANSACTION READ ONLY")
            cursor.execute(
                POSTGRES if postgres else MYSQL,
                (source["schemas"],) if postgres else (source["database"],) * 2,
            )
            return cursor.fetchall()
    except Exception:  # noqa: BLE001 - driver exceptions are not safe to print
        raise CatalogError(
            "source scan: catalog query failed; check metadata privileges or query timeout"
        ) from None


def _qualified_part(value):
    return (
        value
        if re.fullmatch(r"[a-z_][a-z_0-9]*", value)
        else '"' + value.replace('"', '""') + '"'
    )


def build_payload(source, rows):
    schemas = set()
    assets = {}
    database = source["database"]
    for (
        schema,
        table,
        kind,
        comment,
        column,
        dtype,
        nullable,
        ordinal,
        note,
        pk,
        partition,
    ) in rows:
        schemas.add(schema)
        if table is None:
            continue
        if (
            not table.strip()
            or table != table.strip()
            or (column is not None and (not column.strip() or column != column.strip()))
        ):
            raise CatalogError(
                "source scan: DAP cannot represent a blank or whitespace-padded identifier"
            )
        key = schema, table
        if key not in assets:
            # Hash a structured path so dots, quoting and case do not collide.
            identity = json.dumps(
                [database, schema, table], ensure_ascii=False, separators=(",", ":")
            )
            assets[key] = {
                "externalId": "catalog-v1:"
                + hashlib.sha256(identity.encode()).hexdigest(),
                "qualifiedName": ".".join(map(_qualified_part, (schema, table))),
                "database": database,
                "schema": schema,
                "name": table,
                "assetType": kind,
                "description": comment or None,
                "fields": [],
            }
        if column is not None:
            field = {
                "name": column,
                "dataType": dtype,
                "nullable": bool(nullable),
                "ordinalPosition": ordinal,
                "description": note or None,
                "primaryKey": bool(pk),
            }
            if source["type"] == "postgresql":
                field["partitionKey"] = bool(partition)
            assets[key]["fields"].append(field)
    missing = len(set(source["schemas"]) - schemas)
    if missing:
        if source["type"] == "mysql":
            raise CatalogError(
                "source scope: MySQL schema missing or direct schema-wide REFERENCES grant required"
            )
        raise CatalogError(
            f"source scope: {missing} configured schema(s) missing or not visible to this role"
        )
    return {
        "contractVersion": "1.0",
        "source": {
            k: source[k]
            for k in ("type", "name", "namespace", "instance")
            if k in source
        },
        "collector": {"name": "lakehouse-toolkit-dap-catalog", "version": "1.0.0"},
        "assets": [assets[k] for k in sorted(assets)],
    }


def dap_request(session, method, url, stage, expected, **kwargs):
    try:
        response = session.request(
            method, url, timeout=TIMEOUT, allow_redirects=False, **kwargs
        )
    except requests.exceptions.Timeout:
        raise CatalogError(f"{stage}: DAP request timed out") from None
    except (requests.RequestException, ValueError):
        raise CatalogError(
            f"{stage}: DAP request failed; check origin, connectivity and TLS"
        ) from None
    status = response.status_code
    if status != expected:
        hints = {
            401: "check DAP credentials/session",
            403: "check DAP metadata:write permission",
            409: "asset identity conflict",
            413: "scope exceeds request size; narrow the scan",
            422: "DAP Contract rejected the request; check field/asset limits, types and duplicate names",
        }
        hint = hints.get(
            status,
            "upstream server error"
            if status >= 500
            else "unexpected response; check DAP origin",
        )
        # Never relay upstream headers, messages, response bodies or URL values.
        raise CatalogError(f"{stage}: HTTP {status}; {hint}")
    return response


def publish(session, origin, payload, dry_run):
    response = dap_request(
        session,
        "POST",
        origin + INGEST_PATH,
        "DAP ingestion",
        200 if dry_run else 201,
        params={"dryRun": "true" if dry_run else "false"},
        json=payload,
    )
    try:
        body = response.json()
        summary = body["summary"]
        counts = {key: summary[key] for key in ACTIONS}
    except (ValueError, KeyError, TypeError):
        raise CatalogError("DAP ingestion: invalid result envelope") from None
    if (
        body.get("contractVersion") != "1.0"
        or body.get("dryRun") is not dry_run
        or any(type(n) is not int or n < 0 for n in counts.values())
        or sum(counts.values()) != len(payload["assets"])
        or any(
            summary.get(k) != 0
            for k in ("invalid", "conflict", "failed", "deleteCandidate")
        )
    ):
        raise CatalogError(
            "DAP ingestion: incomplete or unexpected result; inspect DAP before retrying"
        )
    return counts


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument("operation", choices=("check", "preview", "sync"))
    args = parser.parse_args(argv)
    try:
        source, origin, (user, password) = load_config(args.config)
        payload = build_payload(source, scan_rows(source))
        assets = payload["assets"]
        print(
            f"source: {source['type']} schemas={len(source['schemas'])} assets={len(assets)} "
            f"columns={sum(len(asset['fields']) for asset in assets)}"
        )
        if not assets:
            raise CatalogError(
                "source scope: no visible relations; check scope and metadata grants"
            )
        with requests.Session() as session:
            session.trust_env = False  # no implicit proxies or .netrc credentials
            dap_request(
                session,
                "POST",
                origin + "/api/auth/login",
                "DAP login",
                200,
                json={"username": user, "password": password},
            )
            if args.operation == "check":
                response = dap_request(
                    session, "GET", origin + "/api/auth/me", "DAP auth", 200
                )
                try:
                    identity = response.json()["data"]["user"]
                except (TypeError, KeyError, ValueError):
                    identity = None
                if not isinstance(identity, str) or identity != user.strip():
                    raise CatalogError(
                        "DAP auth: no matching authenticated user in /api/auth/me"
                    )
                print(
                    "check: source scan and DAP authentication OK; use preview to check ingestion permission"
                )
            else:
                counts = publish(session, origin, payload, args.operation == "preview")
                print(
                    f"{args.operation}: "
                    + " ".join(f"{key}={value}" for key, value in counts.items())
                )
    except CatalogError as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
