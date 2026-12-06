# Copyright 2026 The claude-code-model-gateway Authors.
# SPDX-License-Identifier: Apache-2.0
"""Offline controls of the venue owner's disposal decision for a containment leaf.

Loads hack/conformance-owner.py from beside this file and runs the helpers its
run and its recovery call: the property parse, the canonical cgroup validator,
the disposal predicate, its path observation and the attestation wrapper, the
registration before the launch release, the cgroup capture, the recovery of
every reservation shape and the settlement of a leaf run, on canned properties,
injected path observations, a gated fake release and temporary reservation
files. No systemd manager, cgroup file
system or venue is reached. Exit 0 when every control holds, 1 otherwise, with
one "check: control owner ..." line per failed control on stderr.
"""

import contextlib
import importlib.util
import io
import subprocess
import sys
import tempfile
from collections.abc import Callable
from pathlib import Path
from types import ModuleType
from typing import Any

UNIT = "mgw-run-4242-1700000000.scope"
CGROUP = f"/user.slice/user-1000.slice/user@1000.service/app.slice/{UNIT}"
LOADED = {"LoadState": "loaded", "ActiveState": "inactive"}
COLLECTED = {"LoadState": "not-found", "ActiveState": "inactive"}
EVENTS_EMPTY = ("events", "populated 0\nfrozen 0\n")


def load_owner() -> ModuleType:
    """Import the owner from its file without writing bytecode beside it."""
    sys.dont_write_bytecode = True
    path = Path(__file__).resolve().with_name("conformance-owner.py")
    spec = importlib.util.spec_from_file_location("conformance_owner", path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def proof(state: str, group: str) -> str:
    """The attestation the owner prints for the canned unit and cgroup."""
    return f"unit={UNIT} cgroup={CGROUP} state={state} group={group}"


def raising(exc: BaseException) -> Callable[..., Any]:
    """A stand-in for a stat, a read or a query that fails with exc."""

    def fail(*_args: object) -> Any:
        raise exc

    return fail


def main() -> int:
    owner = load_owner()
    failed: list[str] = []

    def control(label: str, got: object, want: object) -> None:
        if got != want:
            failed.append(f"check: control owner {label}: got {got!r}, want {want!r}")

    # The predicate: parsed properties and a path observation -> attestation.
    rows: list[tuple[str, dict[str, str] | None, tuple[str, str], str]] = [
        (
            "loaded inactive, cgroup absent",
            LOADED,
            ("absent", ""),
            proof("inactive", "absent"),
        ),
        (
            "loaded inactive, populated 0",
            LOADED,
            EVENTS_EMPTY,
            proof("inactive", "populated-0"),
        ),
        (
            "collected, cgroup absent",
            COLLECTED,
            ("absent", ""),
            proof("unloaded", "absent"),
        ),
        (
            "collected, populated 0",
            COLLECTED,
            EVENTS_EMPTY,
            proof("unloaded", "populated-0"),
        ),
        ("LoadState missing", {"ActiveState": "inactive"}, ("absent", ""), ""),
        (
            "LoadState error",
            {"LoadState": "error", "ActiveState": "inactive"},
            ("absent", ""),
            "",
        ),
        ("ActiveState missing", {"LoadState": "loaded"}, ("absent", ""), ""),
        (
            "ActiveState failed",
            {"LoadState": "loaded", "ActiveState": "failed"},
            ("absent", ""),
            "",
        ),
        ("failed query", None, ("absent", ""), ""),
        ("populated 1", LOADED, ("events", "populated 1\nfrozen 0\n"), ""),
        (
            "malformed cgroup.events",
            LOADED,
            ("events", "populated 0 0\nfrozen 0\n"),
            "",
        ),
        ("uncertain path", LOADED, ("unknown", "stat: permission denied"), ""),
    ]
    for label, props, group, want in rows:
        control(
            f"predicate {label}", owner.disposal_proof(UNIT, CGROUP, props, group), want
        )
    control(
        "predicate no recorded cgroup",
        owner.disposal_proof(UNIT, "", LOADED, ("absent", "")),
        "",
    )
    control(
        "predicate unrecorded cgroup",
        owner.disposal_proof(UNIT, "unrecorded", COLLECTED, ("absent", "")),
        "",
    )

    # The path observation: an explicit stat, then the events file.
    seen: list[Path] = []
    group_dir = Path("/sys/fs/cgroup") / CGROUP.lstrip("/")

    def stat_ok(path: Path) -> object:
        seen.append(path)
        return None

    control(
        "observe stat file-not-found",
        owner.observe_group(
            CGROUP,
            raising(FileNotFoundError(2, "gone")),
            raising(AssertionError("read")),
        ),
        ("absent", ""),
    )
    got = owner.observe_group(
        CGROUP, raising(PermissionError(13, "denied")), raising(AssertionError("read"))
    )
    control("observe stat permission error", got[0], "unknown")
    got = owner.observe_group(
        CGROUP, stat_ok, raising(FileNotFoundError(2, "no events"))
    )
    control("observe present cgroup without cgroup.events", got[0], "unknown")
    got = owner.observe_group(CGROUP, stat_ok, raising(PermissionError(13, "denied")))
    control("observe present cgroup with unreadable cgroup.events", got[0], "unknown")
    seen.clear()
    read: list[Path] = []

    def read_events(path: Path) -> str:
        read.append(path)
        return "populated 0\n"

    control(
        "observe readable cgroup.events",
        owner.observe_group(CGROUP, stat_ok, read_events),
        ("events", "populated 0\n"),
    )
    control(
        "observe the recorded path",
        (seen, read),
        ([group_dir], [group_dir / "cgroup.events"]),
    )

    # The attestation wrapper: a failed query is no proof.
    def observe_absent(_cgroup: str) -> tuple[str, str]:
        return "absent", ""

    control(
        "attestation after a failed query",
        owner.disposal(
            UNIT,
            CGROUP,
            raising(subprocess.CalledProcessError(1, "systemctl")),
            observe_absent,
        ),
        "",
    )
    control(
        "attestation after an unparsable query",
        owner.disposal(
            UNIT, CGROUP, raising(ValueError("no '=' in line")), observe_absent
        ),
        "",
    )
    asked: list[tuple[object, ...]] = []

    def query(*args: str) -> dict[str, str]:
        asked.append(args)
        return dict(COLLECTED)

    control(
        "attestation of a collected unit",
        owner.disposal(UNIT, CGROUP, query, observe_absent),
        proof("unloaded", "absent"),
    )
    control(
        "attestation queries both states", asked, [(UNIT, "ActiveState", "LoadState")]
    )

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "active-scope"
        registration = f"unit={UNIT}\nlauncher_pid=4243\nlauncher_start=99\n"

        def settled(recorded: str, attested: str) -> tuple[bool, str]:
            out = io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                kept = owner.settle_leaf(path, UNIT, recorded, attested)
            return kept, out.getvalue()

        # The kept reservation: no attestation keeps the venue reserved for the recorded cgroup.
        path.write_text(registration)
        control(
            "settle with an attestation prints it and keeps nothing",
            settled(CGROUP, proof("inactive", "absent")),
            (False, f"remote: disposal {proof('inactive', 'absent')}\n"),
        )
        control(
            "settle with an attestation leaves the record",
            path.read_text(),
            registration,
        )
        kept, out = settled(CGROUP, "")
        control("settle without an attestation keeps the reservation", kept, True)
        control(
            "settle without an attestation prints none",
            "remote: disposal unit=" in out,
            False,
        )
        control(
            "kept reservation record",
            path.read_text(),
            f"unit={UNIT}\ncgroup={CGROUP}\n",
        )
        control(
            "kept reservation parses", owner.reservation(path), ([UNIT], None, CGROUP)
        )
        path.write_text(registration)
        control(
            "settle without a recorded cgroup keeps the reservation",
            settled("", "")[0],
            True,
        )
        control(
            "kept reservation without a recorded cgroup",
            path.read_text(),
            f"unit={UNIT}\ncgroup=unrecorded\n",
        )
        control(
            "kept reservation without a recorded cgroup parses",
            owner.reservation(path),
            ([UNIT], None, "unrecorded"),
        )
        path.write_text(f"unit={UNIT}\ncgroup=/user.slice/../{UNIT}\n")
        try:
            owner.reservation(path)
            control(
                "kept reservation with a relative cgroup is refused",
                "accepted",
                "ValueError",
            )
        except ValueError:
            pass

    # Recovery of a kept reservation proves the same recorded cgroup or refuses.
    proved: list[tuple[str, str]] = []

    def prove_ok(unit: str, cgroup: str) -> str:
        proved.append((unit, cgroup))
        return f"unit={unit} cgroup={cgroup} state=unloaded group=absent"

    control(
        "recovery with a proof",
        owner.recover_kept(UNIT, CGROUP, prove_ok),
        f"unit={UNIT} cgroup={CGROUP} state=unloaded group=absent",
    )
    control("recovery proves the recorded cgroup", proved, [(UNIT, CGROUP)])
    for label, cgroup, prove in (
        ("recovery without a proof", CGROUP, lambda _u, _c: ""),
        (
            "recovery without a recorded cgroup",
            "unrecorded",
            lambda unit, cgroup: owner.disposal(
                unit, cgroup, lambda *_a: dict(COLLECTED), observe_absent
            ),
        ),
    ):
        try:
            outcome = f"returned {owner.recover_kept(UNIT, cgroup, prove)!r}"
        except RuntimeError:
            outcome = "refused"
        control(label, outcome, "refused")

    # Repeated keys: conflicting duplicates of the properties and of the events
    # the decision reads are refused, through the same parse show uses.
    def parsed(text: str) -> Callable[..., dict[str, str]]:
        return lambda *_args: owner.parse_props(text)

    control(
        "attestation with a repeated LoadState",
        owner.disposal(
            UNIT,
            CGROUP,
            parsed("LoadState=error\nActiveState=inactive\nLoadState=loaded"),
            observe_absent,
        ),
        "",
    )
    control(
        "attestation with a repeated ActiveState",
        owner.disposal(
            UNIT,
            CGROUP,
            parsed("LoadState=loaded\nActiveState=inactive\nActiveState=active"),
            observe_absent,
        ),
        "",
    )
    control(
        "attestation of parsed collected properties",
        owner.disposal(
            UNIT,
            CGROUP,
            parsed("ActiveState=inactive\nLoadState=not-found"),
            observe_absent,
        ),
        proof("unloaded", "absent"),
    )
    control(
        "predicate repeated populated",
        owner.disposal_proof(
            UNIT, CGROUP, LOADED, ("events", "populated 1\npopulated 0\n")
        ),
        "",
    )

    # The one canonical cgroup validator, before any observation.
    other = CGROUP.rsplit("/", 1)[0] + "/mgw-run-1-1.scope"
    for label, cgroup in (
        ("of another scope", other),
        ("with a dot-dot component", f"/user.slice/../{UNIT}"),
        ("relative", CGROUP.lstrip("/")),
        ("with a space", f"/user.slice/a b/{UNIT}"),
    ):
        observed: list[str] = []

        def observe_spy(path: str, seen: list[str] = observed) -> tuple[str, str]:
            seen.append(path)
            return "absent", ""

        control(
            f"attestation of a cgroup {label}",
            (
                owner.disposal(
                    UNIT,
                    cgroup,
                    parsed("LoadState=not-found\nActiveState=inactive"),
                    observe_spy,
                ),
                observed,
            ),
            ("", []),
        )
        control(
            f"predicate cgroup {label}",
            owner.disposal_proof(UNIT, cgroup, COLLECTED, ("absent", "")),
            "",
        )

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "active-scope"
        launcher = (4243, 99)
        legacy = f"unit={UNIT}\nlauncher_pid=4243\nlauncher_start=99\n"
        registered = legacy + "cgroup=unrecorded\n"
        upgraded = legacy + f"cgroup={CGROUP}\n"
        seen_at_release: list[str] = []

        def release() -> None:
            seen_at_release.append(path.read_text() if path.exists() else "<absent>")

        # The gate: the registration is persisted before the one-way release.
        path.write_text(f"pending={UNIT}\n")
        owner.register(path, UNIT, launcher, False, release)
        control(
            "non-leaf registration bytes",
            (path.read_text(), seen_at_release),
            (legacy, [legacy]),
        )
        control(
            "non-leaf registration parses",
            owner.reservation(path),
            ([UNIT], launcher, None),
        )
        seen_at_release.clear()
        path.write_text(f"pending={UNIT}\n")
        owner.register(path, UNIT, launcher, True, release)
        control(
            "leaf registration precedes the release and names the cgroup",
            seen_at_release,
            [registered],
        )
        control(
            "leaf registration parses",
            owner.reservation(path),
            ([UNIT], launcher, "unrecorded"),
        )
        seen_at_release.clear()
        missing = Path(tmp) / "missing" / "active-scope"
        try:
            owner.register(missing, UNIT, launcher, True, release)
            outcome = "returned"
        except OSError:
            outcome = "raised"
        control(
            "a failed registration write never releases",
            (outcome, seen_at_release),
            ("raised", []),
        )

        # Capture: retried until active, upgraded once with the first valid path.
        reported: list[str] = []

        def captured(
            query: Callable[..., dict[str, str]],
        ) -> tuple[tuple[str, bool], str]:
            out = io.StringIO()
            with contextlib.redirect_stderr(out):
                got = owner.capture_cgroup(path, UNIT, launcher, query)
            reported.append(out.getvalue())
            return got, path.read_text()

        path.write_text(registered)
        control(
            "a failed capture leaves the unrecorded registration",
            captured(raising(subprocess.CalledProcessError(1, "systemctl"))),
            (("", False), registered),
        )
        control(
            "a capture before the unit is active leaves the unrecorded registration",
            captured(parsed(f"ActiveState=activating\nControlGroup={CGROUP}")),
            (("", False), registered),
        )
        control(
            "a capture with a repeated property leaves the unrecorded registration",
            captured(
                parsed(
                    f"ActiveState=active\nControlGroup={other}\nControlGroup={CGROUP}"
                )
            ),
            (("", False), registered),
        )
        for label, cgroup in (
            ("of another scope", other),
            ("with a dot-dot component", f"/user.slice/../{UNIT}"),
            ("empty", ""),
        ):
            control(
                f"a capture of a cgroup {label} quarantines the registration as unrecorded",
                captured(parsed(f"ActiveState=active\nControlGroup={cgroup}")),
                (("", True), registered),
            )
            control(
                f"a capture of a cgroup {label} reports the scope, the path and the unrecorded reservation",
                reported[-1],
                f"remote: active ControlGroup {cgroup!r} of {UNIT} is not a canonical "
                "cgroup of that unit; the reservation stays unrecorded\n",
            )
        control(
            "the first valid capture upgrades only the cgroup",
            captured(parsed(f"ActiveState=active\nControlGroup={CGROUP}")),
            ((CGROUP, True), upgraded),
        )
        control(
            "the upgraded registration parses",
            owner.reservation(path),
            ([UNIT], launcher, CGROUP),
        )

        # Abandonment before and after the upgrade: recovery goes through the
        # cgroup branch, in order, and clears only after the exact proof.
        calls: list[tuple[object, ...]] = []

        def stop(pid: int, start: int) -> None:
            calls.append(("stop", pid, start))

        def drain_unit(unit: str) -> None:
            calls.append(("drain", unit))

        def proving(result: str) -> Callable[[str, str], str]:
            def prove(unit: str, cgroup: str) -> str:
                calls.append(("prove", unit, cgroup))
                return result

            return prove

        def recovered(
            record: str, prove: Callable[[str, str], str]
        ) -> tuple[str, list[tuple[object, ...]]]:
            calls.clear()
            path.write_text(record)
            try:
                outcome = f"cleared {owner.recover_record(*owner.reservation(path), stop, drain_unit, prove)!r}"
            except (RuntimeError, ValueError) as exc:
                outcome = f"retained ({type(exc).__name__})"
            return outcome, list(calls)

        exact = f"unit={UNIT} cgroup={CGROUP} state=unloaded group=absent"
        control(
            "recovery of a legacy registration",
            recovered(legacy, proving(exact)),
            ("cleared ''", [("stop", 4243, 99), ("drain", UNIT)]),
        )
        never: list[str] = []

        def real_prove(unit: str, cgroup: str) -> str:
            calls.append(("prove", unit, cgroup))

            def observe_never(path: str) -> tuple[str, str]:
                never.append(path)
                return "absent", ""

            return str(
                owner.disposal(
                    unit,
                    cgroup,
                    parsed("LoadState=not-found\nActiveState=inactive"),
                    observe_never,
                )
            )

        control(
            "recovery of an abandoned unrecorded registration",
            (recovered(registered, real_prove), never),
            (
                (
                    "retained (RuntimeError)",
                    [
                        ("stop", 4243, 99),
                        ("drain", UNIT),
                        ("prove", UNIT, "unrecorded"),
                    ],
                ),
                [],
            ),
        )
        control(
            "recovery of an abandoned upgraded registration without a proof",
            recovered(upgraded, proving("")),
            (
                "retained (RuntimeError)",
                [("stop", 4243, 99), ("drain", UNIT), ("prove", UNIT, CGROUP)],
            ),
        )
        control(
            "recovery of an abandoned upgraded registration with the exact proof",
            recovered(upgraded, proving(exact)),
            (
                f"cleared {exact!r}",
                [("stop", 4243, 99), ("drain", UNIT), ("prove", UNIT, CGROUP)],
            ),
        )
        control(
            "recovery of a registration for another scope's path",
            recovered(legacy + f"cgroup={other}\n", proving(exact)),
            ("retained (ValueError)", []),
        )
        control(
            "recovery of a settled kept record with the exact proof",
            recovered(f"unit={UNIT}\ncgroup={CGROUP}\n", proving(exact)),
            (f"cleared {exact!r}", [("drain", UNIT), ("prove", UNIT, CGROUP)]),
        )

        # The settlement of a leaf run: outcome, status and release in one seam.
        def concluded(attested: str, status: int) -> tuple[int, str, str]:
            path.write_text(upgraded)
            out = io.StringIO()
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
                got = owner.conclude_leaf(path, UNIT, CGROUP, attested, status)
            kept = path.read_text() if path.exists() else "<released>"
            return got, path.with_name("last-outcome").read_text(), kept

        control(
            "conclusion with an attestation keeps the status and releases",
            concluded(exact, 0),
            (0, f"unit={UNIT} class=pass status=0\n", "<released>"),
        )
        control(
            "conclusion of a red with an attestation keeps the failure and releases",
            concluded(exact, 1),
            (1, f"unit={UNIT} class=failure status=1\n", "<released>"),
        )
        control(
            "conclusion without an attestation is no verdict and keeps the reservation",
            concluded("", 0),
            (
                97,
                f"unit={UNIT} class=no-verdict status=97\n",
                f"unit={UNIT}\ncgroup={CGROUP}\n",
            ),
        )

    for line in failed:
        print(line, file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
