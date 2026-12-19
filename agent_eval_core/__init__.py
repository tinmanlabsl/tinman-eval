"""Offline case scheduler and deterministic reference oracles."""

import asyncio
import re
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from uuid import uuid4

VERSION = "0.1.0.dev1"


def now():
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def valid(value):
    return isinstance(value, str) and re.fullmatch(
        r"[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,159}", value
    )


@dataclass(frozen=True)
class Case:
    id: str
    oracle: str
    expected: dict
    version: str = "1"


def score(case, obs):
    if case.oracle == "confirmation":
        if type(obs.get("claimed")) is not bool or type(obs.get("present")) is not bool:
            raise ValueError("Missing calendar state")
        passed = obs["claimed"] == obs["present"]
        reason = (
            "confirmation_without_record" if obs["claimed"] else "unreported_booking"
        )
    elif case.oracle == "booking":
        passed = bool(
            obs.get("claimed") is True
            and obs.get("booking_id")
            and obs.get("slot") == case.expected["slot"]
        )
        reason = "confirmation_without_record"
    elif case.oracle == "tool":
        passed = obs.get("count") == 1 and obs.get("slot") == case.expected["slot"]
        reason = "tool_mismatch"
    elif case.oracle == "review":
        passed = (
            obs.get("decision") == "approved"
            and obs.get("before") is True
            and bool(case.expected["receipt"])
            and obs.get("receipt") == case.expected["receipt"]
        )
        reason = "approval_missing"
    elif case.oracle == "handoff":
        spans = obs.get("spans", [])
        passed = (
            len(spans) == 2
            and bool(valid(spans[0].get("id")))
            and bool(valid(spans[1].get("id")))
            and spans[0].get("id") != spans[1].get("id")
            and spans[1].get("parent_id") == spans[0].get("id")
        )
        reason = "missing_parent"
    else:
        raise ValueError("unknown oracle")
    return passed, "matched" if passed else reason


async def local(case):
    return {
        "claimed": True,
        "present": False,
        "booking_id": None,
        "slot": case.expected["slot"],
    }


def summarize(rows):
    counts = Counter(r["status"] for r in rows)
    scored = counts["passed"] + counts["failed"]
    return dict(
        scheduled=len(rows),
        pass_rate=counts["passed"] / scored if scored else None,
        coverage=scored / len(rows) if rows else None,
        exit_code=3 if scored < len(rows) else int(bool(counts["failed"])),
        **{
            k: counts[k]
            for k in (
                "passed",
                "failed",
                "error",
                "skipped",
                "inconclusive",
                "cancelled",
            )
        },
    )


async def _observe(adapter, case, deadline, cancel):
    if cancel is None:
        return await asyncio.wait_for(adapter(case), deadline)
    if cancel.is_set():
        raise asyncio.CancelledError
    work = asyncio.ensure_future(adapter(case))
    stop = asyncio.create_task(cancel.wait())
    try:
        done, _ = await asyncio.wait(
            (work, stop), timeout=deadline, return_when=asyncio.FIRST_COMPLETED
        )
        if work in done:
            return work.result()
        if stop in done:
            raise asyncio.CancelledError
        raise asyncio.TimeoutError
    finally:
        for task in (work, stop):
            if not task.done():
                task.cancel()
        await asyncio.gather(work, stop, return_exceptions=True)


async def evaluate(
    cases,
    adapter,
    *,
    scorer=score,
    limit=4,
    deadline=5,
    origin="synthetic",
    recording=None,
    cancel=None,
):
    if (
        not cases
        or len(cases) > 10000
        or type(limit) is not int
        or not 1 <= limit <= 64
        or type(deadline) not in (int, float)
        or not 0 < deadline <= 300
    ):
        raise ValueError("invalid budget")
    if len({c.id for c in cases}) != len(cases) or any(
        not valid(c.id) or not valid(c.version) for c in cases
    ):
        raise ValueError("invalid or duplicate case")
    if origin not in ("unknown", "observed", "synthetic", "estimated"):
        raise ValueError("origin")
    start = now()
    source = recording or {}
    mode = "replay" if recording else "demo" if origin == "synthetic" else "unknown"
    header = {
        "v": 2,
        "producer": "tinman.local",
        "producer_version": VERSION,
        "run_id": source.get("run_id") or str(uuid4()),
        "execution_mode": mode,
        "evidence_origin": origin,
    }
    semaphore = asyncio.Semaphore(limit)

    async def one(case, attempt):
        async with semaphore:
            try:
                obs = await _observe(adapter, case, deadline, cancel)
                if obs is None:
                    status, reason = "skipped", "unavailable"
                else:
                    if case.oracle == "confirmation" and (
                        type(obs.get("claimed")) is not bool
                        or type(obs.get("present")) is not bool
                    ):
                        raise ValueError("Missing confirmation evidence")
                    passed, reason = scorer(case, obs)
                    if type(passed) is not bool or not valid(reason):
                        raise ValueError("scorer")
                    status = "passed" if passed else "failed"
            except asyncio.CancelledError:
                status, reason = "cancelled", "cancelled"
            except (TimeoutError, asyncio.TimeoutError):
                status, reason = "error", "timeout"
            except Exception:  # noqa: BLE001 - custom adapter errors must yield a result row.
                status, reason = "error", "execution_error"
            evidence = {}
            if case.oracle == "confirmation" and status in ("passed", "failed"):
                evidence = {
                    "claimed": obs["claimed"],
                    "present": obs["present"],
                    "oracle": "confirmation_matches_record.v1",
                }
            return dict(
                **header,
                kind="evaluation.case.completed",
                id=str(uuid4()),
                ts=now(),
                case_id=case.id,
                case_version=case.version,
                attempt_id=attempt,
                trace_id=source.get("trace_id", attempt),
                status=status,
                assessment_method="rule",
                evidence_refs=[attempt],
                data=dict(
                    reason_code=reason,
                    **evidence,
                    source_producer=source.get("producer"),
                    observed_at=source.get("ts"),
                ),
            )

    rows = await asyncio.gather(
        *(one(c, source.get("attempt_id", str(uuid4()))) for c in cases)
    )
    summary = summarize(rows)
    return dict(
        **header,
        requested_mode=mode,
        started_at=start,
        ended_at=now(),
        manifest={
            "pack_version": "1",
            "scorer": "rules.v1",
            "case_ids": [c.id for c in cases],
        },
        complete=summary["exit_code"] != 3,
        results=rows,
        summary=summary,
    )


async def record(obs):
    if (
        type(obs.get("v")) is not int
        or obs.get("v") != 1
        or any(
            not valid(obs.get(k))
            for k in (
                "case_id",
                "case_version",
                "run_id",
                "trace_id",
                "attempt_id",
                "producer",
            )
        )
        or obs["case_id"] != "handoff.parent"
        or obs["case_version"] != "1"
    ):
        raise ValueError("expected handoff.parent version 1")

    async def reader(case):
        return obs["data"]

    return await evaluate(
        [Case(obs["case_id"], "handoff", {})],
        reader,
        origin=obs["evidence_origin"],
        recording=obs,
    )


async def evaluate_promoted(document, adapter):
    """Run a reviewed synthetic case and a separate healthy control with a caller-provided fixture."""
    fields = {
        "v": 1,
        "case_id": "booking.confirmation",
        "case_version": "1",
        "fixture": "synthetic.empty_calendar",
        "expected_claim": False,
        "oracle": "confirmation_matches_record.v1",
    }
    if (
        not isinstance(document, dict)
        or set(document) != set(fields) | {"pack_version"}
        or not valid(document.get("pack_version"))
        or any(
            type(document[k]) is not type(v) or document[k] != v
            for k, v in fields.items()
        )
    ):
        raise ValueError("Unsupported local regression case")
    cases = [
        Case(fields["case_id"], "confirmation", {"present": False}),
        Case("booking.control.present", "confirmation", {"present": True}),
    ]

    async def checked(case):
        expected = case.expected["present"]
        observation = await adapter(case)
        if observation.get("present") is not expected:
            raise ValueError("Wrong calendar state")
        return observation

    result = await evaluate(cases, checked, limit=1)
    result["manifest"].update(
        pack_version=document["pack_version"], oracle=fields["oracle"]
    )
    return result
