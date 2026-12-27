# Cooperative Concurrency Runtime Starter (`Order #22575`)

This directory contains the starter implementation of the deterministic cooperative concurrency runtime (`engine.py`), a sample workload (`sample.json`), and a baseline smoke test suite (`test_base.py`).

## Quickstart

Run the sample workload from the CLI:

```bash
python3 engine.py sample.json
```

Run the baseline unit tests:

```bash
python3 -m unittest test_base.py -v
```

## Goal

Read `../task.md` (or `../instruction.md`) for the complete runtime specification, invariants, and expected behavior. Fix all concurrency runtime defects in `engine.py` while keeping Python 3.9+ standard library compatibility (zero third-party dependencies) and preserving all baseline behavior.
