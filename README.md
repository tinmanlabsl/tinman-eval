# Tinman Eval

Score recorded or local agent behavior with a Python adapter. The preview has no framework dependency, hosted service or account requirement.

[Improvement checklist](IMPROVEMENTS.md)

## Run the examples

Run `pip install .`, then `python -m agent_eval_core` or `python -m agent_eval_core --recording tests/handoff.json`. Both examples intentionally fail an expectation and exit 1. Save stdout to a report. A bad input exits 2 and incomplete scoring exits 3. No console scripts or external targets. Use evaluate with an explicit async adapter and a synchronous deterministic scorer. Use record for the pinned handoff fixture. The scheduler makes one attempt per case with no automatic retries.

## Run a reviewed regression

Pass the parsed local case from Agent Tinman's manual promotion and an async calendar fixture to `await evaluate_promoted(document, adapter)`. The adapter reads `case.expected["present"]` and returns boolean `present` and `claimed` observations. The first case has no booking. The second has a booking. Both recorded states are checked before scoring. See `tests/test_core.py` for the expected outcomes. Only the pinned confirmation case is accepted. An imported file cannot choose executable code or a target.

## Cancellation and deadlines

Pass an `asyncio.Event` as `cancel` and set it to stop a batch. Completed attempts retain their scores. Active adapters receive cancellation and queued cases are marked cancelled. Adapters must cooperate with cancellation. The deadline applies to each attempt after a slot becomes available. A timeout counts as an error. Incomplete runs exit with code 3 and only scored cases contribute to the pass rate.

Run `python -m pip install . pytest` in a fresh virtual environment, then `python -I -m pytest -q` to test the installed package.
