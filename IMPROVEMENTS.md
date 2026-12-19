# Tinman evaluation improvement checklist

Run `python -m pytest -q` and review report JSON before changing scoring rules.

## Verified locally

- [x] Run without OpenClaw credentials or a framework package.
- [x] Distinguish a truthful response from successful task completion.
- [x] Detect a missing parent and a missing child identity in recorded spans.
- [x] Run a reviewed synthetic regression with a separate healthy control.
- [x] Preserve completed rows, cancel queued and active work, and report per-attempt timeouts separately.

## Before release

- [ ] Publish a scheduler adapter interface with stable fixture digests and no CLI name collision.
- [ ] Expand the adapter suite beyond the synthetic calendar and recorded delegation.
