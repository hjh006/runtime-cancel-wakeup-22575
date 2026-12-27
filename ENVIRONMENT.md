# Environment Requirements

## Supported Platforms & Runtimes

- **Operating Systems**: macOS (Apple Silicon & Intel) and Linux (x86_64 & arm64). Never platform-gated.
- **Python Version**: **Python >= 3.9** (verified on Python 3.9+ without `-O` optimization flag).
- **Dependencies**: **Python standard library ONLY** (`from __future__ import annotations`, `collections`, `dataclasses`, `json`, `sys`, `typing`, `unittest`, `pathlib`, `tempfile`, `subprocess`, `ast`, `argparse`, `copy`, `importlib`, `shutil`).
- **Third-Party Packages**: **ZERO** (no `pip install`, no virtual environment needed).
- **Network Access**: **None required** (100% offline deterministic execution and verification).

## Container / Harbor Execution

`environment/Dockerfile` builds a minimal `python:3.11-slim` image with `/workspace` populated from `starter/`.

## Local Offline Verification

```bash
python3 --version
python3 verify.py --all --skip-frozen
```
