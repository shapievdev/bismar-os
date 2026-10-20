"""Tests for the data-contract engine.

These run without Docker, which is the point: the engine decides whether
"all green" is reported, so its own failure modes have to be checked
somewhere that always runs.

The three properties that matter:

1. every rule declared in a contract is actually collected — ODCS allows
   rules at property, object and contract level, and a rule the engine
   silently skips is worse than no rule, because the contract still reads
   as if it were enforced;
2. an unreachable server is reported as "not checked", never as passed;
3. zero executed rules is a failure, not a success.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
CONTRACTS = ROOT / "governance" / "contracts"


def load_engine():
    """Import check_contracts.py by path.

    It is a script, not a package: the compose service runs it directly,
    and turning it into an installable package to make it importable
    would add packaging just to run one file.
    """
    spec = importlib.util.spec_from_file_location(
        "check_contracts", ROOT / "scripts" / "check_contracts.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    # Регистрация в sys.modules обязательна: dataclasses ищет модуль
    # класса по __module__, и без неё падает на декораторе.
    sys.modules["check_contracts"] = module
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def engine():
    return load_engine()


def test_all_contracts_parse_and_yield_rules(engine):
    contracts = sorted(CONTRACTS.glob("*.yaml"))
    assert contracts, "в governance/contracts нет файлов"

    rules_by_file = {p.name: engine.collect_rules(p) for p in contracts}

    # crosschecks.yaml — не контракт ODCS, правил не даёт.
    assert rules_by_file["crosschecks.yaml"] == []

    data_contracts = {k: v for k, v in rules_by_file.items() if k != "crosschecks.yaml"}
    assert len(data_contracts) >= 4
    for name, rules in data_contracts.items():
        assert rules, f"{name}: ни одного исполняемого правила"

    total = sum(len(v) for v in rules_by_file.values())
    assert total >= 20, f"правил всего {total}, ожидалось не меньше 20"


def test_rules_are_collected_from_all_three_levels(engine):
    """ODCS allows quality rules in three places. All three must run."""
    rules = engine.collect_rules(CONTRACTS / "orders.yaml")
    places = {rule.where for rule in rules}

    assert "контракт" in places, places
    assert any(place.count(".") == 1 for place in places), places
    assert all(rule.query.strip() for rule in rules)
    assert all(rule.assertions for rule in rules)


def test_every_rule_targets_a_known_server(engine):
    for path in CONTRACTS.glob("*.yaml"):
        for rule in engine.collect_rules(path):
            assert rule.server in engine.SERVERS, (path.name, rule.server)


@pytest.mark.parametrize(
    ("value", "assertions", "expected"),
    [
        (0, {"mustBe": 0}, True),
        (3, {"mustBe": 0}, False),
        (5, {"mustBeGreaterThan": 0}, True),
        (0, {"mustBeGreaterThan": 0}, False),
        (17, {"mustBeGreaterThan": 17}, False),
        (18, {"mustBeGreaterThan": 17}, True),
        (1, {"mustNotBe": 0}, True),
        (0, {"mustNotBe": 0}, False),
        (5, {"mustBeLessOrEqualTo": 5}, True),
        (6, {"mustBeLessOrEqualTo": 5}, False),
    ],
)
def test_assertions(engine, value, assertions, expected):
    ok, _ = engine.evaluate(value, assertions)
    assert ok is expected


def test_unreachable_server_is_skipped_not_passed(engine):
    """A dead server must never produce a passing report."""

    class Dead(engine.Server):
        def scalar(self, query: str) -> float:
            raise RuntimeError("connection refused")

        def __init__(self) -> None:
            pass

    rules = engine.collect_rules(CONTRACTS / "orders.yaml")
    original = engine.SERVERS["postgres"]
    engine.SERVERS["postgres"] = Dead()
    try:
        report = engine.Report()
        engine.run_rules(rules, report)
    finally:
        engine.SERVERS["postgres"] = original

    assert report.passed == 0
    assert not report.failed
    assert len(report.skipped) == len(rules)


def test_violation_is_reported_as_failure(engine):
    class Broken(engine.Server):
        def scalar(self, query: str) -> float:
            # Любое правило контракта ждёт здесь ноль.
            return 7.0

        def __init__(self) -> None:
            pass

    rules = engine.collect_rules(CONTRACTS / "orders.yaml")[:1]
    original = engine.SERVERS["postgres"]
    engine.SERVERS["postgres"] = Broken()
    try:
        report = engine.Report()
        engine.run_rules(rules, report)
    finally:
        engine.SERVERS["postgres"] = original

    assert len(report.failed) == 1
    assert report.passed == 0
    assert "получено 7" in report.failed[0]


def test_nothing_checked_exits_with_two(engine, monkeypatch):
    """Zero executed rules must not look like success."""

    class Dead(engine.Server):
        def scalar(self, query: str) -> float:
            raise RuntimeError("connection refused")

        def __init__(self) -> None:
            pass

    monkeypatch.setattr(engine, "CONTRACTS_DIR", CONTRACTS)
    for name in list(engine.SERVERS):
        monkeypatch.setitem(engine.SERVERS, name, Dead())

    assert engine.main() == 2


def test_crosschecks_have_explicit_tolerance(engine):
    """A cross-system check without a stated tolerance is ambiguous."""
    import yaml

    spec = yaml.safe_load((CONTRACTS / "crosschecks.yaml").read_text(encoding="utf-8"))
    assert spec["kind"] == "CrossSystemChecks"
    checks = spec["checks"]
    assert checks

    for check in checks:
        assert "tolerancePercent" in check, check["id"]
        assert check["left"]["server"] in engine.SERVERS
        assert check["right"]["server"] in engine.SERVERS
        # Сравнение системы с собой ничего не проверяет.
        assert check["left"]["server"] != check["right"]["server"], check["id"]
