from __future__ import annotations

"""Hidden test suite runner and weighted scorer for runtime-cancel-wakeup-22575."""

import argparse
import ast
import copy
import importlib.util
import json
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

TESTS_DIR = Path(__file__).resolve().parent
BENCH_ROOT = TESTS_DIR.parent
if str(BENCH_ROOT) not in sys.path:
    sys.path.insert(0, str(BENCH_ROOT))

from tests.cases import CASES  # noqa: E402
from tests.oracle import audit_result  # noqa: E402

# Python 3.9+ stdlib module names (stdlib_module_names was added in 3.10).
_STDLIB_FALLBACK = frozenset(
    {
        "__future__",
        "abc",
        "argparse",
        "array",
        "ast",
        "bisect",
        "collections",
        "contextlib",
        "copy",
        "dataclasses",
        "datetime",
        "decimal",
        "enum",
        "functools",
        "heapq",
        "io",
        "itertools",
        "json",
        "logging",
        "math",
        "operator",
        "os",
        "pathlib",
        "pprint",
        "queue",
        "re",
        "shutil",
        "signal",
        "statistics",
        "string",
        "struct",
        "subprocess",
        "sys",
        "tempfile",
        "textwrap",
        "time",
        "traceback",
        "types",
        "typing",
        "unittest",
        "uuid",
        "warnings",
        "weakref",
    }
)


def _stdlib_names() -> frozenset:
    names = getattr(sys, "stdlib_module_names", None)
    if names is not None:
        return frozenset(names) | {"__future__"}
    return _STDLIB_FALLBACK | frozenset(sys.builtin_module_names)


def check_stdlib_only(engine_path: Path) -> List[str]:
    """Verify engine.py only imports Python standard library modules."""
    stdlib = _stdlib_names()
    src = engine_path.read_text(encoding="utf-8")
    tree = ast.parse(src, filename=str(engine_path))
    disallowed: List[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                top = alias.name.split(".")[0]
                if top not in stdlib:
                    disallowed.append(alias.name)
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0 and node.module:
                top = node.module.split(".")[0]
                if top not in stdlib:
                    disallowed.append(node.module)
    return sorted(set(disallowed))


def load_candidate_engine(candidate_dir: Path) -> Any:
    engine_path = candidate_dir / "engine.py"
    if not engine_path.is_file():
        raise FileNotFoundError(f"Missing engine.py in {candidate_dir}")
    mod_name = f"candidate_engine_{abs(hash(str(engine_path.resolve())))}"
    spec = importlib.util.spec_from_file_location(mod_name, str(engine_path))
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Failed to create module spec for {engine_path}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    try:
        spec.loader.exec_module(mod)
    except Exception:
        sys.modules.pop(mod_name, None)
        raise
    if not hasattr(mod, "run") or not callable(mod.run):
        raise AttributeError(f"{engine_path} does not expose callable run(workload)")
    return mod


def load_weights() -> Dict[str, Any]:
    with open(TESTS_DIR / "weights.json", "r", encoding="utf-8") as fh:
        return json.load(fh)


def evaluate_candidate(
    candidate_dir: Path,
    case_filter: Optional[str] = None,
    check_determinism: bool = True,
) -> Dict[str, Any]:
    engine_path = candidate_dir / "engine.py"
    weights_cfg = load_weights()
    cat_weights = {k: float(v["weight"]) for k, v in weights_cfg["categories"].items()}

    selected_cases = [c for c in CASES if case_filter is None or c["id"] == case_filter]
    if case_filter is not None and not selected_cases:
        raise ValueError(f"Unknown case id: {case_filter!r}")

    global_blockers: List[str] = []
    disallowed = check_stdlib_only(engine_path)
    if disallowed:
        global_blockers.append("B9_NON_STDLIB_IMPORT")

    try:
        mod = load_candidate_engine(candidate_dir)
    except Exception as exc:
        return {
            "candidate": str(candidate_dir),
            "passed": 0,
            "total": len(selected_cases),
            "score": 0.0,
            "blockers": sorted(set(global_blockers + ["B0_LOAD_OR_CRASH"])),
            "load_error": repr(exc),
            "disallowed_imports": disallowed,
            "by_category": {},
            "cases": [],
        }

    results: List[Dict[str, Any]] = []
    by_cat: Dict[str, Dict[str, int]] = {}
    all_blockers = set(global_blockers)

    for case in selected_cases:
        cid = case["id"]
        cat = case["category"]
        wl = case["workload"]
        by_cat.setdefault(cat, {"passed": 0, "total": 0})
        by_cat[cat]["total"] += 1

        try:
            out1 = mod.run(copy.deepcopy(wl))
            ok, errs, blks = audit_result(wl, out1)
            if ok and check_determinism:
                out2 = mod.run(copy.deepcopy(wl))
                if json.dumps(out1, sort_keys=True) != json.dumps(out2, sort_keys=True):
                    ok = False
                    errs.append("Non-deterministic output across repeated runs")
                    blks = sorted(set(blks + ["B8_NON_DETERMINISTIC"]))
        except Exception as exc:
            ok = False
            errs = [f"Unhandled exception: {type(exc).__name__}: {exc}"]
            blks = ["B0_LOAD_OR_CRASH"]

        if ok:
            by_cat[cat]["passed"] += 1
        all_blockers.update(blks)
        results.append(
            {
                "id": cid,
                "category": cat,
                "passed": ok,
                "blockers": blks,
                "errors": errs,
            }
        )

    if case_filter is None:
        weighted_score = 0.0
        for cat, stats in by_cat.items():
            if stats["total"] > 0:
                weighted_score += cat_weights.get(cat, 0.0) * (stats["passed"] / stats["total"])
    else:
        weighted_score = 1.0 if all(r["passed"] for r in results) else 0.0

    passed_count = sum(1 for r in results if r["passed"])
    return {
        "candidate": str(candidate_dir),
        "passed": passed_count,
        "total": len(results),
        "score": round(weighted_score, 6),
        "blockers": sorted(all_blockers),
        "disallowed_imports": disallowed,
        "by_category": by_cat,
        "cases": results,
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Run hidden test suite against a candidate directory.")
    parser.add_argument("--candidate", type=str, help="Directory containing candidate engine.py")
    parser.add_argument("--case", type=str, default=None, help="Run a single case by id")
    parser.add_argument("--list", action="store_true", help="List all hidden cases and exit")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Print JSON output")
    parser.add_argument("--skip-determinism", action="store_true", help="Skip 2nd run determinism check")
    args = parser.parse_args(argv)

    if args.list:
        for idx, c in enumerate(CASES, 1):
            print(f"{idx:2d}. [{c['category']:6s}] {c['id']} - {c['description']}")
        return 0

    if not args.candidate:
        parser.error("--candidate is required unless --list is specified")

    report = evaluate_candidate(
        Path(args.candidate).resolve(),
        case_filter=args.case,
        check_determinism=not args.skip_determinism,
    )

    if args.as_json:
        print(json.dumps(report, indent=2))
    else:
        print(
            f"Candidate: {report['candidate']}\n"
            f"Passed:    {report['passed']}/{report['total']}  "
            f"Weighted Score: {report['score']:.4f}  Blockers: {report['blockers']}"
        )
        for cat, st in sorted(report["by_category"].items()):
            print(f"  - {cat:6s}: {st['passed']}/{st['total']}")
        failed = [r for r in report["cases"] if not r["passed"]]
        if failed:
            print("Failed cases:")
            for r in failed:
                first_err = r["errors"][0] if r["errors"] else "unknown"
                print(f"  * {r['id']} ({r['category']}) blockers={r['blockers']}: {first_err}")

    return 0 if (report["passed"] == report["total"] and not report["blockers"]) else 1


if __name__ == "__main__":
    raise SystemExit(main())
