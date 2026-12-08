#!/usr/bin/env python3
"""Fails if a crate README uses rustdoc-only syntax in a Rust code block.

crates.io and GitHub show each crate's README.md as Markdown, not as rustdoc,
and no build compiles it. In a ```rust block they show a rustdoc hidden line
(`# fn main() {`, `#`) as text, and they do not read an info string with
rustdoc attributes (```rust,no_run) as Rust. Each example in a crate README
must be complete, visible code under a plain ```rust fence.

    python3 scripts/check_crate_readmes.py              # check
    python3 scripts/check_crate_readmes.py --self-test  # the check fails on bad input
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
READMES = sorted((REPO / "crates").glob("*/README.md"))


class Malformed(Exception):
    """A code fence is never closed."""


def findings(text: str) -> list[tuple[int, str]]:
    """(line number, problem) for each rustdoc-only construct; empty when clean."""
    found: list[tuple[int, str]] = []
    fence = ""
    opened_at = 0
    rust = False
    for number, line in enumerate(text.splitlines(), start=1):
        stripped = line.lstrip()
        if not fence:
            for marker in ("```", "~~~"):
                if stripped.startswith(marker):
                    fence = marker
                    opened_at = number
                    info = stripped[len(marker) :].strip()
                    language = info.split()[0] if info else ""
                    rust = language.split(",")[0] == "rust"
                    if "," in language:
                        found.append(
                            (number, f"info string {language!r}: crates.io and GitHub need 'rust'")
                        )
                    break
            continue
        if stripped.startswith(fence) and not stripped[len(fence) :].strip():
            fence = ""
            continue
        if rust and (stripped == "#" or stripped.startswith("# ")):
            found.append((number, f"rustdoc hidden line shown as text: {stripped!r}"))
    if fence:
        raise Malformed(f"the fence opened on line {opened_at} is never closed")
    return found


def self_test() -> list[str]:
    """Each case that does not behave, described; empty when all pass."""
    failed = []
    clean = (
        "# crate\n\n```rust\n#[derive(Debug)]\nstruct A;\n\nfn main() {\n    let _ = A;\n}\n```\n"
        "\n```sh\n# a shell comment\n```\n\n- item:\n\n  ```rust\n  fn f() {}\n  ```\n"
    )

    def expect(name: str, text: str, want: int) -> None:
        try:
            got = len(findings(text))
        except Malformed:
            failed.append(f"{name}: reported as malformed")
            return
        if got != want:
            failed.append(f"{name}: {got} findings, want {want}")

    def expect_malformed(name: str, text: str) -> None:
        try:
            findings(text)
        except Malformed:
            return
        failed.append(f"{name}: not reported as malformed")

    expect("clean", clean, 0)
    expect("hidden line", clean.replace("    let _ = A;\n", "# let _ = A;\n"), 1)
    expect("bare hash", clean.replace("    let _ = A;\n", "#\n"), 1)
    expect("indented hidden line", clean.replace("  fn f() {}", "  # fn f() {}"), 1)
    expect("attributes", clean.replace("```rust\n#[", "```rust,no_run\n#["), 1)
    expect("other language", clean.replace("```sh", "```text"), 0)
    expect("tilde fence", "~~~rust\n# fn main() {}\n~~~\n", 1)
    expect("backticks inside a tilde fence", "~~~rust\nfn f() {}\n```\n# x\n~~~\n", 1)
    expect_malformed("unclosed fence", clean + "```rust\nfn g() {}\n")
    return failed


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        failed = self_test()
        print("\n".join(failed) or "self-test passed")
        return 1 if failed else 0

    failures = 0
    for readme in READMES:
        name = readme.relative_to(REPO)
        try:
            problems = findings(readme.read_text(encoding="utf-8"))
        except Malformed as error:
            print(f"{name}: {error}")
            failures += 1
            continue
        for number, problem in problems:
            print(f"{name}:{number}: {problem}")
        failures += len(problems)
    if failures:
        print("\nWrite each example as complete, visible code under a plain ```rust fence.")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
