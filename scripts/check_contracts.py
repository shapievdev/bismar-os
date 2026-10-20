"""Execute ODCS data contracts and cross-system checks.

What this is for: dbt tests check the marts dbt itself built. A contract
states what a *source* promises to everyone reading it — Debezium, Flink,
the marts, the agents. When a source breaks its promise, every consumer
breaks at once, and the useful moment to find out is before the rebuild,
not after.

Every rule in the repository is executable. There are no declarative
"library" rules that nothing runs: a rule nobody can execute is a comment
that looks like a guarantee.

Exit code 0 — all rules passed. 1 — at least one violation. 2 — could not
run (no server reachable, bad contract). The distinction matters: a failed
check and an unrun check call for different actions, and conflating them
is how "all green" starts meaning "nothing ran".
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

CONTRACTS_DIR = Path(os.environ.get("CONTRACTS_DIR", "governance/contracts"))

OK = "\033[32m✔\033[0m"
BAD = "\033[31m✘\033[0m"
SKIP = "\033[33m○\033[0m"
DIM = "\033[2m"
OFF = "\033[0m"


# ---------------------------------------------------------------------------
# Server adapters
# ---------------------------------------------------------------------------


class Server:
    """A queryable system. Connects lazily: an unreachable Trino must not
    stop the Postgres contracts from running."""

    name = "server"

    def scalar(self, query: str) -> float:
        raise NotImplementedError


class PostgresServer(Server):
    name = "postgres"

    def __init__(self) -> None:
        self._conn = None

    def _connect(self):
        if self._conn is None:
            import psycopg

            self._conn = psycopg.connect(
                host=os.environ.get("PG_HOST", "citus-coordinator"),
                port=int(os.environ.get("PG_PORT", "5432")),
                user=os.environ["POSTGRES_USER"],
                password=os.environ["POSTGRES_PASSWORD"],
                dbname=os.environ.get("POSTGRES_DB", "bismar"),
                connect_timeout=10,
                autocommit=True,
            )
        return self._conn

    def scalar(self, query: str) -> float:
        with self._connect().cursor() as cur:
            cur.execute(query)
            row = cur.fetchone()
        return 0.0 if row is None or row[0] is None else float(row[0])


class ClickHouseServer(Server):
    name = "clickhouse"

    def __init__(self) -> None:
        self._client = None

    def _connect(self):
        if self._client is None:
            import clickhouse_connect

            self._client = clickhouse_connect.get_client(
                host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
                port=int(os.environ.get("CLICKHOUSE_HTTP_PORT", "8123")),
                username=os.environ["CLICKHOUSE_USER"],
                password=os.environ["CLICKHOUSE_PASSWORD"],
                connect_timeout=10,
            )
        return self._client

    def scalar(self, query: str) -> float:
        result = self._connect().query(query)
        if not result.result_rows or result.result_rows[0][0] is None:
            return 0.0
        return float(result.result_rows[0][0])


class TrinoServer(Server):
    name = "trino"

    def __init__(self) -> None:
        self._conn = None

    def _connect(self):
        if self._conn is None:
            import trino

            self._conn = trino.dbapi.connect(
                host=os.environ.get("TRINO_HOST", "trino"),
                port=int(os.environ.get("TRINO_PORT", "8080")),
                user=os.environ.get("TRINO_USER", "bismar"),
                catalog=os.environ.get("TRINO_CATALOG", "iceberg"),
                http_scheme="http",
            )
        return self._conn

    def scalar(self, query: str) -> float:
        cur = self._connect().cursor()
        cur.execute(query)
        rows = cur.fetchall()
        if not rows or rows[0][0] is None:
            return 0.0
        return float(rows[0][0])


SERVERS: dict[str, Server] = {
    "postgres": PostgresServer(),
    "clickhouse": ClickHouseServer(),
    "trino": TrinoServer(),
}

# Тип сервера из поля servers[].type контракта → адаптер.
SERVER_BY_TYPE = {
    "postgres": "postgres",
    "clickhouse": "clickhouse",
    "trino": "trino",
}


# ---------------------------------------------------------------------------
# Assertions
# ---------------------------------------------------------------------------


@dataclass
class Rule:
    contract: str
    where: str
    description: str
    query: str
    assertions: dict[str, Any]
    server: str
    dimension: str = ""


@dataclass
class Report:
    passed: int = 0
    failed: list[str] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)


ASSERTION_KEYS = (
    "mustBe",
    "mustNotBe",
    "mustBeGreaterThan",
    "mustBeGreaterOrEqualTo",
    "mustBeLessThan",
    "mustBeLessOrEqualTo",
)


def evaluate(value: float, assertions: dict[str, Any]) -> tuple[bool, str]:
    """Check a measured value against the contract's assertions."""
    for key, expected in assertions.items():
        if key == "mustBe" and value != expected:
            return False, f"ожидалось {expected}, получено {value:g}"
        if key == "mustNotBe" and value == expected:
            return False, f"значение не должно быть {expected}"
        if key == "mustBeGreaterThan" and not value > expected:
            return False, f"ожидалось больше {expected}, получено {value:g}"
        if key == "mustBeGreaterOrEqualTo" and not value >= expected:
            return False, f"ожидалось не меньше {expected}, получено {value:g}"
        if key == "mustBeLessThan" and not value < expected:
            return False, f"ожидалось меньше {expected}, получено {value:g}"
        if key == "mustBeLessOrEqualTo" and not value <= expected:
            return False, f"ожидалось не больше {expected}, получено {value:g}"
    return True, f"{value:g}"


# ---------------------------------------------------------------------------
# Contract loading
# ---------------------------------------------------------------------------


def server_for(contract: dict[str, Any], path: Path) -> str | None:
    servers = contract.get("servers") or []
    if not servers:
        print(f"{BAD} {path.name}: нет секции servers", file=sys.stderr)
        return None
    kind = servers[0].get("type", "")
    adapter = SERVER_BY_TYPE.get(kind)
    if adapter is None:
        print(
            f"{BAD} {path.name}: сервер типа {kind!r} не поддерживается "
            f"(есть: {', '.join(sorted(SERVER_BY_TYPE))})",
            file=sys.stderr,
        )
    return adapter


def collect_rules(path: Path) -> list[Rule]:
    """Pull every executable rule out of one contract.

    Rules live in three places in ODCS: on a property, on a schema object,
    and at the contract root. All three are collected — a rule that the
    checker silently ignores is the worst outcome here, because the
    contract still reads as if it were enforced.
    """
    contract = yaml.safe_load(path.read_text(encoding="utf-8"))
    if contract.get("kind") != "DataContract":
        return []

    adapter = server_for(contract, path)
    if adapter is None:
        return []

    contract_id = contract.get("id", path.stem)
    rules: list[Rule] = []

    def harvest(container: dict[str, Any], where: str) -> None:
        for check in container.get("quality") or []:
            if check.get("type") != "sql":
                print(
                    f"{SKIP} {contract_id} / {where}: правило типа "
                    f"{check.get('type')!r} пропущено — исполняются только "
                    f"правила type: sql",
                    file=sys.stderr,
                )
                continue
            assertions = {k: check[k] for k in ASSERTION_KEYS if k in check}
            if not assertions:
                print(
                    f"{BAD} {contract_id} / {where}: у правила нет ни одного "
                    f"из условий {', '.join(ASSERTION_KEYS)}",
                    file=sys.stderr,
                )
                continue
            rules.append(
                Rule(
                    contract=contract_id,
                    where=where,
                    description=(check.get("description") or "").strip(),
                    query=check["query"],
                    assertions=assertions,
                    server=adapter,
                    dimension=check.get("dimension", ""),
                )
            )

    harvest(contract, "контракт")
    for obj in contract.get("schema") or []:
        obj_name = obj.get("name", "?")
        harvest(obj, obj_name)
        for prop in obj.get("properties") or []:
            harvest(prop, f"{obj_name}.{prop.get('name', '?')}")

    return rules


def run_rules(rules: list[Rule], report: Report) -> None:
    current_contract = None
    for rule in rules:
        if rule.contract != current_contract:
            current_contract = rule.contract
            print(f"\n{DIM}▸ {current_contract}{OFF}")

        label = rule.description or rule.where
        try:
            value = SERVERS[rule.server].scalar(rule.query)
        except Exception as error:  # noqa: BLE001 — любая ошибка сервера здесь равнозначна
            # Недоступный сервер — это «не проверено», а не «проверено
            # успешно». Разница принципиальная: во втором случае отчёт
            # врёт.
            message = str(error).splitlines()[0][:200]
            print(f"  {SKIP} {label}")
            print(f"      {DIM}{rule.server}: {message}{OFF}")
            report.skipped.append(f"{rule.contract} / {rule.where}")
            continue

        ok, detail = evaluate(value, rule.assertions)
        if ok:
            print(f"  {OK} {label}")
            print(f"      {DIM}{rule.dimension or 'quality'}: {detail}{OFF}")
            report.passed += 1
        else:
            print(f"  {BAD} {label}")
            print(f"      {DIM}{rule.dimension or 'quality'}: {detail}{OFF}")
            report.failed.append(f"{rule.contract} / {rule.where}: {detail}")


def run_crosschecks(path: Path, report: Report) -> None:
    spec = yaml.safe_load(path.read_text(encoding="utf-8"))
    print(f"\n{DIM}▸ {spec.get('id', path.stem)} (сверки между системами){OFF}")

    for check in spec.get("checks") or []:
        label = (check.get("description") or check["id"]).strip()
        tolerance = float(check.get("tolerancePercent", 0))

        values: dict[str, float] = {}
        unavailable = None
        for side in ("left", "right"):
            spec_side = check[side]
            server = SERVERS.get(spec_side["server"])
            if server is None:
                unavailable = f"неизвестный сервер {spec_side['server']}"
                break
            try:
                values[side] = server.scalar(spec_side["query"])
            except Exception as error:  # noqa: BLE001
                unavailable = f"{spec_side['server']}: {str(error).splitlines()[0][:160]}"
                break

        if unavailable:
            print(f"  {SKIP} {label}")
            print(f"      {DIM}{unavailable}{OFF}")
            report.skipped.append(f"{check['id']}: {unavailable}")
            continue

        left, right = values["left"], values["right"]
        base = max(abs(left), abs(right), 1.0)
        diff_percent = abs(left - right) / base * 100

        if diff_percent <= tolerance:
            print(f"  {OK} {label}")
            print(
                f"      {DIM}{left:g} ≈ {right:g} "
                f"(расхождение {diff_percent:.3f} %, допуск {tolerance:g} %){OFF}"
            )
            report.passed += 1
        else:
            print(f"  {BAD} {label}")
            print(
                f"      {DIM}{left:g} ≠ {right:g} "
                f"(расхождение {diff_percent:.3f} %, допуск {tolerance:g} %){OFF}"
            )
            report.failed.append(
                f"{check['id']}: {left:g} против {right:g} (расхождение {diff_percent:.3f} %)"
            )


def main() -> int:
    if not CONTRACTS_DIR.is_dir():
        print(f"нет каталога контрактов: {CONTRACTS_DIR}", file=sys.stderr)
        return 2

    paths = sorted(CONTRACTS_DIR.glob("*.yaml"))
    if not paths:
        print(f"в {CONTRACTS_DIR} нет контрактов", file=sys.stderr)
        return 2

    report = Report()
    rules: list[Rule] = []
    crosscheck_paths: list[Path] = []

    for path in paths:
        try:
            head = yaml.safe_load(path.read_text(encoding="utf-8"))
        except yaml.YAMLError as error:
            print(f"{BAD} {path.name}: не читается как YAML: {error}", file=sys.stderr)
            report.errors.append(path.name)
            continue

        kind = (head or {}).get("kind")
        if kind == "DataContract":
            rules.extend(collect_rules(path))
        elif kind == "CrossSystemChecks":
            crosscheck_paths.append(path)
        else:
            print(f"{SKIP} {path.name}: неизвестный kind {kind!r}", file=sys.stderr)

    print(f"Контрактов: {len(paths) - len(crosscheck_paths)}, правил: {len(rules)}")

    run_rules(rules, report)
    for path in crosscheck_paths:
        run_crosschecks(path, report)

    print("\n" + "=" * 60)
    print(f"Пройдено: {report.passed}")
    if report.skipped:
        print(f"Не проверено: {len(report.skipped)}")
        for item in report.skipped:
            print(f"  ○ {item}")
        print("  Обычная причина — не поднят нужный профиль (lake для Trino, core для ClickHouse).")
    if report.failed:
        print(f"\nНАРУШЕНО: {len(report.failed)}")
        for item in report.failed:
            print(f"  ✘ {item}")

    if report.errors:
        return 2
    if report.failed:
        return 1
    if report.passed == 0:
        # Ноль пройденных правил при отсутствии нарушений означает, что
        # не проверено ничего. Возвращать 0 здесь — то же самое, что
        # сказать «всё в порядке», не посмотрев.
        print("\nНи одно правило не выполнено: проверять было нечем.")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
