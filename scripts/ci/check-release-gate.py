#!/usr/bin/env python3
"""
Fails when release.yml can publish to npm or create a GitHub release without
waiting for the release gate (#1986).

release.yml and release-gate.yml used to both trigger on tag pushes and run
side by side. The gate's verdict could not stop a publish that had already
happened. Now release.yml calls the gate as a reusable workflow, and every job
that publishes must:

  * list the gate job in `needs`, and
  * check `needs.<gate>.outputs.approved == 'true'` in its own `if`.

The second rule matters because a job guarded with `!cancelled()` (needed so an
override can proceed) would otherwise run after a failed gate.

Usage:
  python3 scripts/ci/check-release-gate.py              # check the workflows
  python3 scripts/ci/check-release-gate.py --self-test  # prove the check catches regressions
"""

import copy
import re
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
RELEASE = ROOT / ".github/workflows/release.yml"
GATE = ROOT / ".github/workflows/release-gate.yml"
GATE_REF = "./.github/workflows/release-gate.yml"


def triggers(workflow):
    # PyYAML reads the bare key `on` as the boolean True.
    on = workflow.get("on", workflow.get(True))
    if isinstance(on, str):
        return {on: None}
    if isinstance(on, list):
        return {name: None for name in on}
    return on or {}


def publishes(job):
    """True when a job pushes packages to npm or creates a GitHub release."""
    for step in job.get("steps") or []:
        run = step.get("run") or ""
        if re.search(r"\bpnpm publish\b", run) and "--dry-run" not in run:
            return True
        if (step.get("uses") or "").startswith("softprops/action-gh-release"):
            return True
    return False


def needs_list(job):
    needs = job.get("needs") or []
    return [needs] if isinstance(needs, str) else list(needs)


def check(release, gate):
    errors = []

    gate_triggers = triggers(gate)
    if "workflow_call" not in gate_triggers:
        errors.append("release-gate.yml must have a workflow_call trigger so release.yml can wait for it")
    if "push" in gate_triggers:
        errors.append(
            "release-gate.yml must not trigger on push: release.yml runs it, and a second "
            "parallel copy cannot block a publish"
        )
    call = gate_triggers.get("workflow_call") or {}
    if "approved" not in (call.get("outputs") or {}):
        errors.append("release-gate.yml workflow_call must expose an 'approved' output")

    jobs = release.get("jobs") or {}
    gate_jobs = [name for name, job in jobs.items() if job.get("uses") == GATE_REF]
    if not gate_jobs:
        errors.append(f"release.yml has no job that uses {GATE_REF}")
        return errors
    gate_job = gate_jobs[0]
    verdict = re.compile(
        r"needs\.%s\.outputs\.approved\s*==\s*'true'" % re.escape(gate_job)
    )

    publishing = [name for name, job in jobs.items() if publishes(job)]
    if not publishing:
        errors.append("release.yml has no publish step; update this check if publishing moved")

    for name in publishing:
        job = jobs[name]
        if gate_job not in needs_list(job):
            errors.append(f"job '{name}' publishes but does not need '{gate_job}'")
        if not verdict.search(str(job.get("if") or "")):
            errors.append(
                f"job '{name}' publishes but its if: does not check "
                f"needs.{gate_job}.outputs.approved == 'true'"
            )
    return errors


def self_test(release, gate):
    """Each broken variant must be rejected, and the real workflows accepted."""
    cases = []

    def variant(label, mutate):
        r, g = copy.deepcopy(release), copy.deepcopy(gate)
        mutate(r, g)
        cases.append((label, r, g))

    def drop_gate_need(r, g):
        for job in r["jobs"].values():
            if publishes(job):
                job["needs"] = [n for n in needs_list(job) if n != "release-gate"]

    def drop_verdict(r, g):
        for job in r["jobs"].values():
            if publishes(job):
                job["if"] = "${{ !cancelled() }}"

    def drop_gate_job(r, g):
        r["jobs"] = {k: v for k, v in r["jobs"].items() if v.get("uses") != GATE_REF}

    def parallel_gate(r, g):
        triggers(g)["push"] = {"tags": ["v*.*.*"]}

    def no_call(r, g):
        on = triggers(g)
        on.pop("workflow_call", None)

    variant("publish job does not need the gate", drop_gate_need)
    variant("publish job ignores the gate verdict", drop_verdict)
    variant("release.yml does not call the gate", drop_gate_job)
    variant("gate also runs in parallel on tag push", parallel_gate)
    variant("gate is not callable", no_call)

    failures = []
    if check(release, gate):
        failures.append("the real workflows should pass")
    for label, r, g in cases:
        if not check(r, g):
            failures.append(f"not caught: {label}")
    return failures


def main():
    release = yaml.safe_load(RELEASE.read_text())
    gate = yaml.safe_load(GATE.read_text())

    if "--self-test" in sys.argv[1:]:
        failures = self_test(release, gate)
        for f in failures:
            print(f"✗ {f}")
        if failures:
            return 1
        print("✓ Release gate check self-test passed")
        return 0

    errors = check(release, gate)
    for e in errors:
        print(f"✗ {e}")
    if errors:
        return 1
    print("✓ npm publish and GitHub release wait for the release gate")
    return 0


if __name__ == "__main__":
    sys.exit(main())
