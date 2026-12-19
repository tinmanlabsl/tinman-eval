import asyncio

import pytest

from agent_eval_core import Case, evaluate


def test_partial_batch_cancel_stops_running_and_queued_work():
    async def run():
        cancel = asyncio.Event()
        started = []
        cleaned = []

        async def adapter(case):
            started.append(case.id)
            if case.id == "finished":
                return {"claimed": False, "present": False}
            try:
                cancel.set()
                await asyncio.Event().wait()
            finally:
                cleaned.append(case.id)

        cases = [Case(k, "confirmation", {}) for k in ("finished", "running", "queued")]
        report = await evaluate(cases, adapter, limit=1, deadline=0.1, cancel=cancel)
        assert started == ["finished", "running"]
        assert cleaned == ["running"]
        assert [x["status"] for x in report["results"]] == [
            "passed",
            "cancelled",
            "cancelled",
        ]
        assert report["summary"]["scheduled"] == 3
        assert report["summary"]["coverage"] == 1 / 3
        assert report["summary"]["pass_rate"] == 1
        assert report["summary"]["exit_code"] == 3
        assert not report["complete"]
        assert not (asyncio.all_tasks() - {asyncio.current_task()})

    asyncio.run(run())


def test_deadline_releases_slot_and_preserves_every_attempt():
    async def adapter(case):
        if case.id == "slow":
            await asyncio.Event().wait()
        return {"claimed": True, "present": False}

    cases = [Case(k, "confirmation", {}) for k in ("slow", "other")]
    report = asyncio.run(evaluate(cases, adapter, limit=1, deadline=0.05))
    assert [r["data"]["reason_code"] for r in report["results"]] == [
        "timeout",
        "confirmation_without_record",
    ]
    assert len({r["attempt_id"] for r in report["results"]}) == 2
    assert report["summary"]["coverage"] == 0.5
    assert report["summary"]["pass_rate"] == 0
    assert report["summary"]["exit_code"] == 3


@pytest.mark.parametrize(
    "kwargs", [{"limit": 1.5}, {"limit": True}, {"deadline": True}]
)
def test_invalid_budgets_are_refused(kwargs):
    with pytest.raises(ValueError):
        asyncio.run(evaluate([Case("case", "confirmation", {})], None, **kwargs))
