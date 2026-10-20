"""Create domains, teams and classifications in OpenMetadata.

Declarative and idempotent: the catalog structure is described in
`catalog.yaml` next to this file, and the script makes the catalog match
it. Running it twice changes nothing — which matters, because it runs on
every `make up-governance`.

Why domains come before ingestion: a catalog where every table belongs to
nobody is a list of tables. The domain is what turns "fct_sales_daily"
into "a commerce asset owned by the commercial team", and nobody will
assign that by hand to a thousand tables after the fact.
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

import yaml

OM_URL = os.environ.get("OPENMETADATA_URL", "http://openmetadata:8585/api").rstrip("/")
TOKEN = os.environ.get("OM_ADMIN_TOKEN", "")
CATALOG = Path(__file__).with_name("catalog.yaml")


def request(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
) -> tuple[int, Any]:
    """Call the OpenMetadata API. Returns (status, body)."""
    url = f"{OM_URL}{path}"
    data = json.dumps(payload).encode() if payload is not None else None
    # S310: схема адреса задана конфигурацией окружения (http внутри
    # docker-сети), пользовательского ввода в URL нет.
    req = urllib.request.Request(url, data=data, method=method)  # noqa: S310
    req.add_header("Authorization", f"Bearer {TOKEN}")
    req.add_header("Content-Type", "application/json")

    try:
        with urllib.request.urlopen(req, timeout=60) as response:  # noqa: S310 — адрес из конфига
            body = response.read()
            return response.status, json.loads(body) if body else None
    except urllib.error.HTTPError as error:
        body = error.read().decode(errors="replace")
        try:
            parsed = json.loads(body)
        except json.JSONDecodeError:
            parsed = {"raw": body}
        return error.code, parsed
    except urllib.error.URLError as error:
        print(f"  ✘ каталог недоступен: {error.reason}", file=sys.stderr)
        raise SystemExit(1) from error


def put(path: str, payload: dict[str, Any], what: str) -> bool:
    """Create or update an entity.

    PUT, not POST: OpenMetadata treats PUT as create-or-update, which is
    exactly what idempotent bootstrap needs. POST would return 409 on the
    second run and the script would have to tell "already exists" apart
    from "invalid payload" by parsing the error text.
    """
    status, body = request("PUT", path, payload)
    if status in (200, 201):
        print(f"  ✔ {what}")
        return True
    detail = body.get("message") if isinstance(body, dict) else body
    print(f"  ✘ {what}: HTTP {status}: {detail}", file=sys.stderr)
    return False


def main() -> int:
    if not TOKEN:
        print("OM_ADMIN_TOKEN не задан", file=sys.stderr)
        return 1

    spec = yaml.safe_load(CATALOG.read_text(encoding="utf-8"))
    failures = 0

    print("Домены:")
    for domain in spec.get("domains", []):
        ok = put(
            "/v1/domains",
            {
                "name": domain["name"],
                "displayName": domain["displayName"],
                "description": domain["description"],
                # Aggregate: домен владеет данными и отвечает за них.
                # Consumer-aligned означал бы «домен только потребляет»,
                # а здесь у каждого домена есть свои источники.
                "domainType": domain.get("domainType", "Aggregate"),
            },
            f"домен {domain['name']}",
        )
        failures += 0 if ok else 1

    print("Команды:")
    for team in spec.get("teams", []):
        ok = put(
            "/v1/teams",
            {
                "name": team["name"],
                "displayName": team["displayName"],
                "description": team["description"],
                "teamType": team.get("teamType", "Group"),
            },
            f"команда {team['name']}",
        )
        failures += 0 if ok else 1

    print("Классификации и теги:")
    for classification in spec.get("classifications", []):
        ok = put(
            "/v1/classifications",
            {
                "name": classification["name"],
                "displayName": classification["displayName"],
                "description": classification["description"],
                # mutuallyExclusive для критичности: у таблицы не может
                # быть одновременно уровня critical и low, и запрет
                # на уровне каталога надёжнее договорённости.
                "mutuallyExclusive": classification.get("mutuallyExclusive", False),
            },
            f"классификация {classification['name']}",
        )
        failures += 0 if ok else 1
        if not ok:
            continue

        for tag in classification.get("tags", []):
            tag_ok = put(
                "/v1/tags",
                {
                    "classification": classification["name"],
                    "name": tag["name"],
                    "displayName": tag.get("displayName", tag["name"]),
                    "description": tag["description"],
                },
                f"  тег {classification['name']}.{tag['name']}",
            )
            failures += 0 if tag_ok else 1

    if failures:
        print(f"\nОшибок: {failures}", file=sys.stderr)
        return 1

    print("\nСтруктура каталога готова.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
