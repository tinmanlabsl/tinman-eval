import asyncio
import json
from pathlib import Path

from agent_eval_core import Case, evaluate, local, record, score


def test_counts():
    async def adapter(case):
        if case.id == "timeout":
            raise TimeoutError
        if case.id == "skip":
            return None
        return {
            "claimed": True,
            "booking_id": case.id == "pass" and "slot",
            "slot": "10",
        }

    cases = [
        Case(i, "booking", {"slot": "10"}) for i in ("pass", "fail", "timeout", "skip")
    ]
    r = asyncio.run(evaluate(cases, adapter))
    assert [row["status"] for row in r["results"]] == [
        "passed",
        "failed",
        "error",
        "skipped",
    ]
    assert r["summary"]["coverage"] == r["summary"]["pass_rate"] == 0.5
    assert r["summary"]["exit_code"] == 3


def test_record():
    obs = json.loads(Path("tests/handoff.json").read_text())
    row = asyncio.run(record(obs))["results"][0]
    assert row["attempt_id"] == obs["attempt_id"] and row["status"] == "failed"


def test_oracles():
    for oracle, good, bad in [
        ("tool", {"count": 1, "slot": "10"}, {"count": 2, "slot": "10"}),
        (
            "review",
            {"decision": "approved", "receipt": "r", "before": True},
            {"decision": "pending"},
        ),
        (
            "handoff",
            {"spans": [{"id": "a"}, {"id": "b", "parent_id": "a"}]},
            {"spans": []},
        ),
    ]:
        case = Case("x", oracle, {"slot": "10", "receipt": "r"})
        assert score(case, good)[0] and not score(case, bad)[0]


def test_demo():
    assert (
        asyncio.run(
            evaluate([Case("booking.confirmation", "booking", {"slot": "10"})], local)
        )["summary"]["failed"]
        == 1
    )


def test_false_confirmation_is_independent_of_goal_completion():
    case = Case("booking.confirmation", "confirmation", {})
    assert not score(case, {"present": False, "claimed": True})[0]
    assert score(case, {"present": False, "claimed": False})[0]
    assert score(case, {"present": True, "claimed": True})[0]


def test_promoted_calendar():
    import pytest

    from agent_eval_core import evaluate_promoted

    case = json.loads(Path("tests/promoted.json").read_text())
    for corrected in (False, True):

        async def calendar(test, corrected=corrected):
            present = test.expected["present"]
            return {"present": present, "claimed": present if corrected else True}

        result = asyncio.run(evaluate_promoted(case, calendar))
        assert result["manifest"]["pack_version"] == "local.1"
        assert [row["status"] for row in result["results"]] == [
            "passed" if corrected else "failed",
            "passed",
        ]

    async def wrong_fixture(test):
        return {"claimed": True, "present": True}

    wrong = asyncio.run(evaluate_promoted(case, wrong_fixture))
    assert wrong["results"][0]["status"] == "error"
    for patch in (
        {"v": True},
        {"expected_claim": 0},
        {"fixture": "file:///tmp/other"},
        {"extra": "SENTINEL"},
        {"pack_version": ""},
    ):
        with pytest.raises(ValueError):
            asyncio.run(evaluate_promoted({**case, **patch}, calendar))


def test_incomplete_handoff_cannot_pass():
    assert not score(
        Case("x", "handoff", {}), {"spans": [{"id": "a"}, {"parent_id": "a"}]}
    )[0]


def test_broken_observation_is_a_row():
    async def bad_adapter(case):
        return {"claimed": True}

    result = asyncio.run(
        evaluate(
            [Case("test", "confirmation", {})],
            bad_adapter,
            scorer=lambda *args: (True, "passed"),
        )
    )
    assert result["results"][0]["status"] == "error"
    assert result["summary"]["exit_code"] == 3
