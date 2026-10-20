"""Assign domains, owners and criticality tags to ingested tables.

Ingestion brings in schemas; it does not know that `fct_sales_daily`
belongs to commerce and `fct_stock_current` to logistics. This script
applies that mapping, declared in `assignments.yaml`, after every
ingestion run.

Why by pattern and not by hand: 19 dbt models, ~30 operational tables
and every new one that appears. A mapping nobody maintains is worse than
none — it quietly becomes wrong, and the catalog starts lying about who
owns what.

Tables that match no rule are listed at the end rather than silently
left alone: an unowned table is the thing this whole exercise exists to
surface.
"""

from __future__ import annotations

import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import yaml

OM_URL = os.environ.get("OPENMETADATA_URL", "http://openmetadata:8585/api").rstrip("/")
TOKEN = os.environ.get("OM_BOT_TOKEN") or os.environ.get("OM_ADMIN_TOKEN", "")
ASSIGNMENTS = Path(__file__).with_name("assignments.yaml")


def call(method: str, path: str, payload: Any = None, content_type: str | None = None):
    url = f"{OM_URL}{path}"
    data = json.dumps(payload).encode() if payload is not None else None
    # S310: схема адреса задана конфигурацией окружения (http внутри
    # docker-сети), пользовательского ввода в URL нет.
    req = urllib.request.Request(url, data=data, method=method)  # noqa: S310
    req.add_header("Authorization", f"Bearer {TOKEN}")
    req.add_header("Content-Type", content_type or "application/json")
    try:
        with urllib.request.urlopen(req, timeout=120) as response:  # noqa: S310 — адрес из конфига
            body = response.read()
            return response.status, json.loads(body) if body else None
    except urllib.error.HTTPError as error:
        raw = error.read().decode(errors="replace")
        try:
            return error.code, json.loads(raw)
        except json.JSONDecodeError:
            return error.code, {"raw": raw}
    except urllib.error.URLError as error:
        print(f"каталог недоступен: {error.reason}", file=sys.stderr)
        raise SystemExit(1) from error


def list_tables() -> list[dict[str, Any]]:
    """Page through every table in the catalog."""
    tables: list[dict[str, Any]] = []
    after = None
    while True:
        query = {"limit": 100, "fields": "domains,owners,tags"}
        if after:
            query["after"] = after
        status, body = call("GET", "/v1/tables?" + urllib.parse.urlencode(query))
        if status != 200 or not isinstance(body, dict):
            print(f"не удалось получить список таблиц: HTTP {status}", file=sys.stderr)
            return tables
        tables.extend(body.get("data", []))
        after = (body.get("paging") or {}).get("after")
        if not after:
            return tables


def patch_table(table_id: str, operations: list[dict[str, Any]]) -> bool:
    """Apply a JSON Patch.

    PATCH, not PUT: PUT would require sending the whole entity back, and
    anything we failed to echo — a description written by a human in the
    UI, a tag added by dbt — would be erased.
    """
    status, body = call(
        "PATCH",
        f"/v1/tables/{table_id}",
        operations,
        content_type="application/json-patch+json",
    )
    if status in (200, 201):
        return True
    detail = body.get("message") if isinstance(body, dict) else body
    print(f"    ✘ PATCH вернул {status}: {detail}", file=sys.stderr)
    return False


def entity_ref(kind: str, name: str) -> dict[str, Any] | None:
    status, body = call("GET", f"/v1/{kind}/name/{urllib.parse.quote(name)}")
    if status != 200 or not isinstance(body, dict):
        print(f"  ✘ не нашёл {kind}/{name}: HTTP {status}", file=sys.stderr)
        return None
    return {"id": body["id"], "type": kind.rstrip("s")}


def main() -> int:
    if not TOKEN:
        print("нет токена для каталога", file=sys.stderr)
        return 1

    spec = yaml.safe_load(ASSIGNMENTS.read_text(encoding="utf-8"))
    rules = spec.get("rules", [])

    # Ссылки на домены и команды разрешаются один раз: иначе на каждую
    # таблицу уходило бы два лишних запроса.
    domains: dict[str, dict[str, Any]] = {}
    teams: dict[str, dict[str, Any]] = {}
    for rule in rules:
        if rule.get("domain") and rule["domain"] not in domains:
            ref = entity_ref("domains", rule["domain"])
            if ref:
                domains[rule["domain"]] = ref
        if rule.get("owner") and rule["owner"] not in teams:
            ref = entity_ref("teams", rule["owner"])
            if ref:
                teams[rule["owner"]] = ref

    tables = list_tables()
    print(f"В каталоге таблиц: {len(tables)}")

    assigned = 0
    unmatched: list[str] = []

    for table in tables:
        fqn = table.get("fullyQualifiedName", "")
        rule = next(
            (r for r in rules if re.search(r["pattern"], fqn)),
            None,
        )
        if rule is None:
            unmatched.append(fqn)
            continue

        operations: list[dict[str, Any]] = []

        domain_ref = domains.get(rule.get("domain", ""))
        if domain_ref and not table.get("domains"):
            # add, а не replace: у таблицы может быть несколько доменов,
            # и replace на пустом списке падает с 400.
            operations.append({"op": "add", "path": "/domains", "value": [domain_ref]})

        owner_ref = teams.get(rule.get("owner", ""))
        if owner_ref and not table.get("owners"):
            operations.append({"op": "add", "path": "/owners", "value": [owner_ref]})

        existing_tags = {t.get("tagFQN") for t in (table.get("tags") or [])}
        wanted_tags = [tag for tag in rule.get("tags", []) if tag not in existing_tags]
        if wanted_tags:
            merged = list(table.get("tags") or []) + [
                {
                    "tagFQN": tag,
                    "source": "Classification",
                    "labelType": "Manual",
                    "state": "Confirmed",
                }
                for tag in wanted_tags
            ]
            operations.append({"op": "add", "path": "/tags", "value": merged})

        if not operations:
            continue

        print(f"  {fqn} → домен {rule.get('domain')}, владелец {rule.get('owner')}")
        if patch_table(table["id"], operations):
            assigned += 1

    print(f"\nОбновлено таблиц: {assigned}")

    if unmatched:
        # Печатаем, а не замалчиваем: таблица без владельца — это
        # ровно то, что каталог должен показывать, а не прятать.
        print(f"\nБез правила назначения ({len(unmatched)}):")
        for fqn in sorted(unmatched)[:40]:
            print(f"  - {fqn}")
        if len(unmatched) > 40:
            print(f"  … и ещё {len(unmatched) - 40}")
        print("\nДобавьте правило в governance/openmetadata/assignments.yaml")

    return 0


if __name__ == "__main__":
    sys.exit(main())
