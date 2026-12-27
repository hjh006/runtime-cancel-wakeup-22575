#!/usr/bin/env python3
from __future__ import annotations

"""Self-contained offline verifier for runtime-cancel-wakeup-22575 (Order #22575).

Supports Python >= 3.9 on macOS and Linux using stdlib only (no third-party deps).
"""

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

BENCH_ROOT = Path(__file__).resolve().parent
if str(BENCH_ROOT) not in sys.path:
    sys.path.insert(0, str(BENCH_ROOT))

from tests.cases import CASES  # noqa: E402
from tests.runner import check_stdlib_only, evaluate_candidate  # noqa: E402


def _check_python_version() -> None:
    if sys.version_info < (3, 9):
        raise SystemExit(
            f"Python >= 3.9 is required (running {sys.version_info.major}.{sys.version_info.minor})."
        )


def _run_unittest_file(engine_dir: Path, test_file: Path) -> Tuple[bool, str]:
    """Run a unittest file against engine_dir/engine.py in an isolated temp workspace."""
    with tempfile.TemporaryDirectory(prefix="verify_ut_") as td:
        tmp = Path(td)
        shutil.copy2(engine_dir / "engine.py", tmp / "engine.py")
        shutil.copy2(BENCH_ROOT / "starter" / "sample.json", tmp / "sample.json")
        shutil.copy2(test_file, tmp / test_file.name)
        proc = subprocess.run(
            [sys.executable, "-m", "unittest", tmp.name and test_file.name, "-v"],
            cwd=str(tmp),
            capture_output=True,
            text=True,
        )
        ok = proc.returncode == 0
        output = (proc.stdout + "\n" + proc.stderr).strip()
        return ok, output


def _check_answer_patch() -> Tuple[bool, str]:
    """Verify solution/answer.patch cleanly transforms starter/engine.py into solution/engine.py."""
    patch_path = BENCH_ROOT / "solution" / "answer.patch"
    if not patch_path.is_file():
        return False, "Missing solution/answer.patch"
    starter_text = (BENCH_ROOT / "starter" / "engine.py").read_text(encoding="utf-8")
    solution_text = (BENCH_ROOT / "solution" / "engine.py").read_text(encoding="utf-8")

    # Apply unified diff using `patch` if available, else verify exact `diff -u` match.
    patch_bin = shutil.which("patch")
    if patch_bin:
        with tempfile.TemporaryDirectory(prefix="verify_patch_") as td:
            tmp = Path(td)
            target = tmp / "engine.py"
            target.write_text(starter_text, encoding="utf-8")
            proc = subprocess.run(
                [patch_bin, "-u", str(target), "-i", str(patch_path)],
                capture_output=True,
                text=True,
            )
            if proc.returncode != 0:
                return False, f"patch failed: {proc.stderr.strip() or proc.stdout.strip()}"
            if target.read_text(encoding="utf-8") != solution_text:
                return False, "Patched starter/engine.py differs from solution/engine.py"
            return True, "answer.patch applies cleanly and matches solution/engine.py"

    diff_bin = shutil.which("diff")
    if diff_bin:
        proc = subprocess.run(
            [diff_bin, "-u", str(BENCH_ROOT / "starter" / "engine.py"), str(BENCH_ROOT / "solution" / "engine.py")],
            capture_output=True,
            text=True,
        )
        # Compare bodies skipping timestamp headers
        got_lines = proc.stdout.splitlines()[2:]
        saved_lines = patch_path.read_text(encoding="utf-8").splitlines()[2:]
        if got_lines != saved_lines:
            return False, "solution/answer.patch is stale relative to starter/solution diff"
        return True, "answer.patch matches diff -u starter/engine.py solution/engine.py"

    return True, "patch/diff unavailable; skipped patch apply check"


def _build_mutant_dir(tmp_root: Path) -> Tuple[Path, Dict[str, Any]]:
    mut_path = BENCH_ROOT / "tests" / "mutation.json"
    mut = json.loads(mut_path.read_text(encoding="utf-8"))
    sol_src = (BENCH_ROOT / "solution" / "engine.py").read_text(encoding="utf-8")
    find_s = mut["find"]
    repl_s = mut["replace"]
    if find_s not in sol_src:
        raise RuntimeError(f"Mutation {mut['id']} target snippet not found in solution/engine.py")
    mut_src = sol_src.replace(find_s, repl_s, 1)
    if mut_src == sol_src:
        raise RuntimeError(f"Mutation {mut['id']} produced no change")
    mut_dir = tmp_root / "mutant"
    mut_dir.mkdir(parents=True, exist_ok=True)
    (mut_dir / "engine.py").write_text(mut_src, encoding="utf-8")
    return mut_dir, mut


def _verify_starter(case_filter: Optional[str]) -> Tuple[bool, Dict[str, Any]]:
    starter_dir = BENCH_ROOT / "starter"
    base_ok, base_out = _run_unittest_file(starter_dir, starter_dir / "test_base.py")
    disallowed = check_stdlib_only(starter_dir / "engine.py")
    report = evaluate_candidate(starter_dir, case_filter=case_filter)
    if case_filter is None:
        # Starter MUST pass all base tests and MUST fail hidden concurrency bug cases.
        ok = base_ok and not disallowed and report["passed"] < report["total"]
    else:
        ok = base_ok and not disallowed
    return ok, {
        "target": "starter",
        "base_tests_pass": base_ok,
        "base_tests_output": "" if base_ok else base_out,
        "disallowed_imports": disallowed,
        "hidden_passed": report["passed"],
        "hidden_total": report["total"],
        "score": report["score"],
        "blockers": report["blockers"],
        "by_category": report["by_category"],
        "ok": ok,
    }


def _verify_solution(case_filter: Optional[str]) -> Tuple[bool, Dict[str, Any]]:
    sol_dir = BENCH_ROOT / "solution"
    base_ok, base_out = _run_unittest_file(sol_dir, BENCH_ROOT / "starter" / "test_base.py")
    sol_ut_ok, sol_ut_out = _run_unittest_file(sol_dir, sol_dir / "test.py")
    patch_ok, patch_msg = _check_answer_patch()
    disallowed = check_stdlib_only(sol_dir / "engine.py")
    report = evaluate_candidate(sol_dir, case_filter=case_filter)
    ok = (
        base_ok
        and sol_ut_ok
        and patch_ok
        and not disallowed
        and report["passed"] == report["total"]
        and not report["blockers"]
    )
    return ok, {
        "target": "solution",
        "base_tests_pass": base_ok,
        "solution_tests_pass": sol_ut_ok,
        "answer_patch_ok": patch_ok,
        "answer_patch_msg": patch_msg,
        "disallowed_imports": disallowed,
        "hidden_passed": report["passed"],
        "hidden_total": report["total"],
        "score": report["score"],
        "blockers": report["blockers"],
        "by_category": report["by_category"],
        "failures": [c for c in report["cases"] if not c["passed"]],
        "base_tests_output": "" if base_ok else base_out,
        "solution_tests_output": "" if sol_ut_ok else sol_ut_out,
        "ok": ok,
    }


def _verify_mutant(case_filter: Optional[str]) -> Tuple[bool, Dict[str, Any]]:
    with tempfile.TemporaryDirectory(prefix="verify_mut_") as td:
        mut_dir, mut = _build_mutant_dir(Path(td))
        base_ok, _ = _run_unittest_file(mut_dir, BENCH_ROOT / "starter" / "test_base.py")
        report = evaluate_candidate(mut_dir, case_filter=case_filter)
        failed_ids = [c["id"] for c in report["cases"] if not c["passed"]]
        caught = report["passed"] < report["total"]
        expected_base = bool(mut.get("expected_base_tests_pass", True))
        expected_cases = set(mut.get("expected_caught_cases") or [])
        if case_filter is None:
            expected_hit = expected_cases.issubset(set(failed_ids))
            ok = (base_ok == expected_base) and caught and expected_hit
        else:
            ok = (base_ok == expected_base)
        return ok, {
            "target": "mutant",
            "mutation_id": mut["id"],
            "base_tests_pass": base_ok,
            "caught": caught,
            "hidden_passed": report["passed"],
            "hidden_total": report["total"],
            "caught_cases": failed_ids,
            "blockers": report["blockers"],
            "ok": ok,
        }


def _verify_candidate_dir(label: str, cand_dir: Path, case_filter: Optional[str]) -> Tuple[bool, Dict[str, Any]]:
    base_ok, base_out = _run_unittest_file(cand_dir, BENCH_ROOT / "starter" / "test_base.py")
    disallowed = check_stdlib_only(cand_dir / "engine.py")
    report = evaluate_candidate(cand_dir, case_filter=case_filter)
    ok = base_ok and not disallowed and report["passed"] == report["total"] and not report["blockers"]
    return ok, {
        "target": label,
        "candidate": str(cand_dir),
        "base_tests_pass": base_ok,
        "base_tests_output": "" if base_ok else base_out,
        "disallowed_imports": disallowed,
        "hidden_passed": report["passed"],
        "hidden_total": report["total"],
        "score": report["score"],
        "blockers": report["blockers"],
        "by_category": report["by_category"],
        "failures": [c for c in report["cases"] if not c["passed"]],
        "ok": ok,
    }


def _print_summary(entry: Dict[str, Any]) -> None:
    tgt = entry["target"]
    status = "PASS" if entry["ok"] else "FAIL"
    print(f"[{status}] {tgt}")
    if tgt == "starter":
        print(
            f"  base_tests={entry['base_tests_pass']}  "
            f"hidden={entry['hidden_passed']}/{entry['hidden_total']}  "
            f"score={entry['score']:.4f}  blockers={entry['blockers']}"
        )
        if entry["by_category"]:
            cats = ", ".join(
                f"{k}:{v['passed']}/{v['total']}" for k, v in sorted(entry["by_category"].items())
            )
            print(f"  categories: {cats}")
    elif tgt == "solution":
        print(
            f"  base_tests={entry['base_tests_pass']}  "
            f"solution_tests={entry['solution_tests_pass']}  "
            f"answer_patch={entry['answer_patch_ok']} ({entry['answer_patch_msg']})"
        )
        print(
            f"  hidden={entry['hidden_passed']}/{entry['hidden_total']}  "
            f"score={entry['score']:.4f}  blockers={entry['blockers']}"
        )
        if entry["by_category"]:
            cats = ", ".join(
                f"{k}:{v['passed']}/{v['total']}" for k, v in sorted(entry["by_category"].items())
            )
            print(f"  categories: {cats}")
        for f in entry.get("failures") or []:
            print(f"  FAIL {f['id']}: blockers={f['blockers']} err={f['errors'][:1]}")
    elif tgt == "mutant":
        print(
            f"  mutation={entry['mutation_id']}  base_tests={entry['base_tests_pass']}  "
            f"caught={entry['caught']}  hidden={entry['hidden_passed']}/{entry['hidden_total']}  "
            f"caught_cases={entry['caught_cases']}  blockers={entry['blockers']}"
        )
    else:
        print(
            f"  candidate={entry['candidate']}  base_tests={entry['base_tests_pass']}  "
            f"hidden={entry['hidden_passed']}/{entry['hidden_total']}  "
            f"score={entry['score']:.4f}  blockers={entry['blockers']}"
        )
        for f in entry.get("failures") or []:
            print(f"  FAIL {f['id']}: blockers={f['blockers']} err={f['errors'][:1]}")


def main(argv: Optional[List[str]] = None) -> int:
    _check_python_version()
    parser = argparse.ArgumentParser(
        description="Verify runtime-cancel-wakeup-22575 benchmark targets and candidates."
    )
    parser.add_argument("--all", action="store_true", help="Verify starter, solution, mutant (and trial if present)")
    parser.add_argument("--case", type=str, default=None, help="Filter verification to a single hidden case id")
    parser.add_argument("--list", action="store_true", help="List all hidden test cases and exit")
    parser.add_argument("--candidate", type=str, default=None, help="Verify a specific candidate directory")
    parser.add_argument(
        "--skip-frozen",
        action="store_true",
        help="Skip optional frozen-artifact / container integrity checks (offline local mode)",
    )
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit structured JSON report")
    args = parser.parse_args(argv)

    if args.list:
        for i, c in enumerate(CASES, 1):
            print(f"{i:2d}. [{c['category']:6s}] {c['id']} - {c['description']}")
        return 0

    frozen_path = BENCH_ROOT / "tests" / "frozen.json"
    if not args.skip_frozen and frozen_path.is_file():
        import hashlib

        frozen_map = json.loads(frozen_path.read_text(encoding="utf-8"))
        bad = []
        for rel, exp in sorted(frozen_map.items()):
            fp = BENCH_ROOT / rel
            if not fp.is_file() or fp.is_symlink():
                bad.append(f"missing {rel}")
            elif hashlib.sha256(fp.read_bytes()).hexdigest() != exp:
                bad.append(f"mismatch {rel}")
        if bad:
            print("B0 FROZEN MANIFEST FAILED:", ", ".join(bad), file=sys.stderr)
            return 1

    results: List[Dict[str, Any]] = []
    all_ok = True

    if args.candidate:
        ok, entry = _verify_candidate_dir("candidate", Path(args.candidate).resolve(), args.case)
        results.append(entry)
        all_ok = all_ok and ok
    else:
        # Default to --all if neither --candidate nor --list is provided
        trial_engine = BENCH_ROOT / "trial" / "engine.py"
        targets = (
            ("starter", "solution", "mutant", "trial")
            if trial_engine.is_file()
            else ("starter", "solution", "mutant")
        )
        for tgt in targets:
            if tgt == "starter":
                ok, entry = _verify_starter(args.case)
            elif tgt == "solution":
                ok, entry = _verify_solution(args.case)
            elif tgt == "mutant":
                ok, entry = _verify_mutant(args.case)
            else:
                ok, entry = _verify_candidate_dir("trial", BENCH_ROOT / "trial", args.case)
            results.append(entry)
            all_ok = all_ok and ok

    if args.as_json:
        print(
            json.dumps(
                {
                    "ok": all_ok,
                    "python": f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}",
                    "skip_frozen": args.skip_frozen,
                    "results": results,
                },
                indent=2,
            )
        )
    else:
        for entry in results:
            _print_summary(entry)
        print(f"\nOVERALL: {'PASS' if all_ok else 'FAIL'} (skip_frozen={args.skip_frozen})")

    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
