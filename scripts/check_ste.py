#!/usr/bin/env python3
"""Holds the documentation and the Rust comments to the ASD-STE100 rules a script can check.

`ste_check.py` examines each tracked Markdown file and the comments of each
tracked Rust file, with the terms of `ste-terms.txt`. A finding of level E
fails this check, unless `ste_accepted.json` records it. A finding of level R
needs a person and does not fail the check.

    python3 scripts/check_ste.py              # check
    python3 scripts/check_ste.py --tighten    # drop accepted findings that are gone
    python3 scripts/check_ste.py --self-test  # the check fails on bad input
    python3 scripts/check_ste.py --bootstrap  # record every current finding

An accepted finding is a quoted message, a name, or a sentence that the checker
reads incorrectly. It is recorded by file, rule, message and sentence, not by
line, so it survives an edit above it. `--tighten` never adds a finding.
`--bootstrap` records the current tree, so its output is reviewed like a hand
edit.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
CHECKER = REPO / "scripts" / "ste_check.py"
TERMS = REPO / "ste-terms.txt"
ACCEPTED = REPO / "scripts" / "ste_accepted.json"
SKIP = ("third_party/", "crates/ytsaurus-proto/src/generated/")

# file, rule, message, sentence
Key = tuple[str, str, str, str]
Finding = dict[str, str | int]


def key(finding: Finding) -> Key:
    return (
        str(finding["file"]),
        str(finding["rule"]),
        str(finding["message"]),
        str(finding["text"]),
    )


def tracked_files() -> list[str]:
    listed = subprocess.run(
        ["git", "ls-files", "*.md", "*.rs"], capture_output=True, text=True, cwd=REPO, check=True
    ).stdout.split()
    return [path for path in listed if not path.startswith(SKIP)]


def errors(paths: list[str], root: Path, terms: Path | None) -> list[Finding]:
    """The level E findings of the checker for `paths`, which are relative to `root`."""
    if not paths:
        return []
    with tempfile.TemporaryDirectory() as scratch:
        report = Path(scratch) / "report.json"
        command = [sys.executable, str(CHECKER), "--quiet", "--json", str(report)]
        if terms is not None:
            command += ["--terms", str(terms)]
        # The exit status is 1 when there is a finding, so it does not show a crash.
        # A crash writes no report, and the read below fails.
        done = subprocess.run([*command, *paths], capture_output=True, text=True, cwd=root)
        if not report.exists():
            raise RuntimeError(f"ste_check.py wrote no report:\n{done.stderr}")
        found: list[Finding] = json.loads(report.read_text(encoding="utf-8"))["findings"]
    return [finding for finding in found if finding["level"] == "E"]


def unaccepted(found: list[Finding], accepted: list[Finding]) -> list[Finding]:
    """The findings that the accepted list does not cover, each accepted entry used once."""
    left = Counter(key(entry) for entry in accepted)
    new = []
    for finding in found:
        if left[key(finding)] > 0:
            left[key(finding)] -= 1
        else:
            new.append(finding)
    return new


def record(found: list[Finding]) -> list[Finding]:
    entries: list[Finding] = [
        dict(zip(("file", "rule", "message", "text"), key(finding), strict=True))
        for finding in found
    ]
    return sorted(entries, key=key)


def tighten(found: list[Finding], accepted: list[Finding]) -> list[Finding]:
    """The accepted entries that still occur. Never adds one."""
    present = Counter(key(finding) for finding in found)
    kept = []
    for entry in accepted:
        if present[key(entry)] > 0:
            present[key(entry)] -= 1
            kept.append(entry)
    return record(kept)


def self_test() -> list[str]:
    """Each case that does not behave, described; empty when all pass."""
    failed = []

    def expect(name: str, got: object, want: object) -> None:
        if got != want:
            failed.append(f"{name}: got {got!r}, want {want!r}")

    with tempfile.TemporaryDirectory() as scratch:
        root = Path(scratch)
        (root / "bad.md").write_text(
            "The client shouldn't utilize the cache; it has flushed the data.\n", encoding="utf-8"
        )
        (root / "bad.rs").write_text(
            "/// The data proxy has been restarted in order to apply it.\nfn f() {}\n",
            encoding="utf-8",
        )
        (root / "good.md").write_text(
            "The client sends the request to the heavy proxy.\n", encoding="utf-8"
        )
        (root / "good.rs").write_text(
            "/// Returns the `HeavyProxy` that the client uses.\nfn f() {}\n", encoding="utf-8"
        )
        terms = root / "terms.txt"
        terms.write_text(
            "[nouns]\nheavy proxy\n[avoid]\ndata proxy = heavy proxy\n", encoding="utf-8"
        )

        def rules(path: str) -> set[str]:
            return {str(f["rule"]) for f in errors([path], root, terms)}

        # A contraction, a word that is not approved, a semicolon and a perfect tense.
        expect("bad markdown", rules("bad.md") >= {"1.1", "3.2", "4.2", "8.1"}, True)
        # A perfect tense and a term that the list says to avoid, in a Rust comment.
        expect("bad rust", rules("bad.rs") >= {"1.1", "3.2"}, True)
        named = [str(f["message"]) for f in errors(["bad.rs"], root, terms)]
        expect("avoided term", any("heavy proxy" in message for message in named), True)
        # An avoided term next to punctuation.
        (root / "paren.md").write_text("The client uses a node (a data proxy).\n", encoding="utf-8")
        named = [str(f["message"]) for f in errors(["paren.md"], root, terms)]
        expect("avoided term in parentheses", len(named), 1)
        expect("clean markdown", rules("good.md"), set())
        expect("clean rust", rules("good.rs"), set())

        found = errors(["bad.md"], root, terms)
        expect("nothing accepted", len(unaccepted(found, [])), len(found))
        expect("all accepted", unaccepted(found, record(found)), [])
        # An accepted entry covers one finding, not each copy of it.
        expect("one entry, two copies", len(unaccepted(found + found, record(found))), len(found))
        # A different line is the same finding. A different sentence is not.
        moved = [{**finding, "line": 99} for finding in found]
        expect("moved lines", unaccepted(moved, record(found)), [])
        edited = [{**finding, "text": "A different sentence."} for finding in found]
        expect("edited sentence", len(unaccepted(edited, record(found))), len(found))
        # --tighten never adds an entry, and it drops an entry that is gone.
        expect("tighten adds nothing", tighten(found, []), [])
        expect("tighten keeps what occurs", tighten(found, record(found)), record(found))
        expect("tighten drops what is gone", tighten([], record(found)), [])
    return failed


def main() -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--tighten", action="store_true")
    mode.add_argument("--bootstrap", action="store_true")
    mode.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        failed = self_test()
        print("\n".join(failed) or "self-test passed")
        return 1 if failed else 0

    found = errors(tracked_files(), REPO, TERMS)
    if args.bootstrap:
        ACCEPTED.write_text(json.dumps(record(found), indent=2) + "\n", encoding="utf-8")
        return 0
    accepted: list[Finding] = (
        json.loads(ACCEPTED.read_text(encoding="utf-8")) if ACCEPTED.exists() else []
    )
    if args.tighten:
        kept = tighten(found, accepted)
        ACCEPTED.write_text(json.dumps(kept, indent=2) + "\n", encoding="utf-8")
        return 0
    new = unaccepted(found, accepted)
    for finding in new:
        print(f"{finding['file']}:{finding['line']}: {finding['rule']} {finding['message']}")
        print(f"    | {finding['text']}")
    if new:
        print(
            f"\n{len(new)} not written to ASD-STE100. Correct the sentence, or add a technical "
            "term to ste-terms.txt. See *Writing* in AGENTS.md."
        )
    return 1 if new else 0


if __name__ == "__main__":
    sys.exit(main())
