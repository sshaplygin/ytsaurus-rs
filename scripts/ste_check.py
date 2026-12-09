#!/usr/bin/env python3
"""Mechanical checks of documentation against the ASD-STE100 writing rules.

`check_ste.py` runs this checker on the repository and is what CI calls. Run
this file directly to see each finding of one file, the level R findings
included:

    python3 scripts/ste_check.py README.md docs/*.md        # Markdown
    python3 scripts/ste_check.py crates/ytsaurus-job/src/lib.rs   # comments in code
    python3 scripts/ste_check.py --json out.json docs/writing-a-job.md

It reads `ste-terms.txt` from the current directory, and the general software
terms from `ste_software_terms.txt` next to this file. The standard is
copyrighted and is not in this repository, so the vocabulary check knows only
the frequent words that the standard does not approve, not its full dictionary.

Levels:
  E  a rule is broken and the check is reliable (length, contraction, semicolon,
     a word that is not approved, a verb form that is not permitted)
  R  review: a pattern that is frequently a violation, but a person must decide
     (possible passive, -ing form, two instructions)

The checker cannot know if an approved word has its approved meaning, if a
paragraph has one topic, or if the text is true. A clean report is necessary,
not sufficient. Exit status: 1 if there is an E finding, 0 if not.
"""

import argparse
import ast
import io
import json
import os
import re
import sys
import tokenize

HERE = os.path.dirname(os.path.abspath(__file__))

PROC_MAX = 20
DESC_MAX = 25
PARA_MAX = 6

# Words that are not approved and that software documentation uses frequently.
# The right column is a starting point: the alternative must keep the meaning,
# and a different sentence construction is frequently better (rule 9.1).
AVOID = {
    "should": "must (obligation); if ... (condition)",
    "shall": "must",
    "may": "can; possibly",
    "might": "can; possibly",
    "would": "will; can",
    "need": "it is necessary; must",
    "needs": "it is necessary; must",
    "needed": "necessary",
    "require": "it is necessary; must have",
    "requires": "it is necessary; must have",
    "required": "necessary",
    "ensure": "make sure",
    "ensures": "makes sure",
    "verify": "make sure; do a check",
    "verifies": "makes sure",
    "allow": "let",
    "allows": "lets",
    "allowed": "permitted",
    "provide": "give; supply",
    "provides": "gives; supplies",
    "provided": "gave; supplied",
    "perform": "do",
    "performs": "does",
    "performed": "did",
    "utilize": "use",
    "utilizes": "uses",
    "utilized": "used",
    "execute": "do; start",
    "executes": "does; starts",
    "executed": "did; started",
    "create": "make",
    "creates": "makes",
    "created": "made",
    "obtain": "get",
    "obtains": "gets",
    "choose": "select",
    "chooses": "selects",
    "begin": "start",
    "begins": "starts",
    "modify": "change",
    "modifies": "changes",
    "modified": "changed",
    "determine": "find; calculate; make sure",
    "determines": "finds; calculates",
    "indicate": "show",
    "indicates": "shows",
    "displays": "shows",
    "avoid": "prevent; do not ...",
    "avoids": "prevents",
    "attempt": "try",
    "attempts": "tries",
    "retain": "keep",
    "retains": "keeps",
    "remain": "stay",
    "remains": "stays",
    "exceed": "be more than",
    "exceeds": "is more than",
    "reach": "get to; touch",
    "reaches": "gets to",
    "assume": "think (or give the fact)",
    "assumes": "thinks",
    "consider": "think",
    "guarantee": "make sure",
    "guarantees": "makes sure",
    "handle": "use; do",
    "handles": "uses; does",
    "manage": "control",
    "implement": "do; make; have",
    "implements": "does; makes; has",
    "expect": "think; must be",
    "expects": "must have",
    "notice": "see; find",
    "notices": "sees",
    "locate": "find",
    "locates": "finds",
    "via": "through; with",
    "within": "in",
    "upon": "on; when",
    "per": "for each",
    "prior": "before",
    "whilst": "while",
    "amongst": "between",
    "however": "but",
    "therefore": "thus; as a result",
    "hence": "thus",
    "though": "but",
    "whenever": "each time; when",
    "whether": "if",
    "just": "only; immediately",
    "simply": "(remove)",
    "currently": "at this time",
    "typically": "usually",
    "normally": "usually",
    "often": "frequently",
    "several": "some",
    "multiple": "many; more than one",
    "entire": "all; full",
    "whole": "all; full",
    "various": "different",
    "additional": "more; other",
    "further": "more",
    "appropriate": "applicable; correct",
    "enough": "sufficient",
    "big": "large",
    "little": "small",
    "quick": "fast",
    "huge": "very large",
    "tiny": "very small",
    "wrong": "incorrect",
    "proper": "correct",
    "properly": "correctly",
    "prior to": "before",
    "in order to": "to",
    "due to": "because of",
    "such as": "for example (in a new sentence)",
    "as well as": "and",
    "according to": "refer to",
    "instead of": "as an alternative to; not ... but",
    "rather than": "not ... but",
    "a number of": "some",
    "a lot of": "many; much",
    "make use of": "use",
    "is able to": "can",
    "are able to": "can",
    "be able to": "can",
    "in case of": "if",
    "as long as": "while; if",
    "at least": "a minimum of; ... or more",
    "at most": "a maximum of; not more than",
    "no longer": "not",
    "please": "(remove)",
    "option": "alternative; or name the item (technical noun)",
    "issue": "problem; defect",
    "issues": "problems; defects",
    "bug": "defect (or a technical noun in your term list)",
    "way": "procedure; method",
    "ways": "procedures; methods",
    "kind": "type",
    "kinds": "types",
    "reason": "cause",
    "reasons": "causes",
    "purpose": "function",
    "feature": "function (or a technical noun)",
    "detail": "data; information",
    "details": "data; information",
    "amount": "quantity",
    "main": "primary",
    "specific": "specified; applicable",
    "particular": "specified",
}
AVOID.update(
    {
        "able": "can",
        "unable": "cannot",
        "already": "(remove)",
        "among": "in",
        "appear": "show; it is possible that",
        "appears": "shows",
        "carry out": "do",
        "compute": "calculate",
        "computes": "calculates",
        "confirm": "make sure",
        "confirms": "makes sure",
        "correspond": "agree",
        "corresponds": "agrees",
        "depend": "if ...; change with",
        "depends": "if ...; changes with",
        "describe": "give; tell",
        "describes": "gives; tells",
        "detect": "find",
        "detects": "finds",
        "differ": "be different",
        "differs": "is different",
        "difficult": "not easy",
        "every": "each; all",
        "exclude": "not include",
        "excludes": "does not include",
        "exist": "be (there is ...)",
        "exists": "is (there is ...)",
        "explain": "tell; give",
        "explains": "tells; gives",
        "fail": "if ... not; be unsatisfactory",
        "fails": "if ... not; is unsatisfactory",
        "few": "some; a small number of",
        "fix": "repair; correct (adjective)",
        "fixes": "repairs",
        "generate": "make; give",
        "generates": "makes; gives",
        "happen": "occur",
        "happens": "occurs",
        "have to": "must; or write the command",
        "has to": "must",
        "impossible": "not possible",
        "improve": "make better",
        "improves": "makes better",
        "insert": "put",
        "inserts": "puts",
        "inside": "in",
        "outside": "external; out of",
        "match": "agree; be the same as",
        "matches": "agrees; is the same as",
        "never": "do not; not",
        "once": "one time; when",
        "over": "more than; above",
        "under": "less than; below",
        "partial": "not full",
        "proceed": "continue",
        "proceeds": "continues",
        "produce": "make; give",
        "produces": "makes; gives",
        "reduce": "decrease",
        "reduces": "decreases",
        "repeat": "do again",
        "represent": "show",
        "represents": "shows",
        "restart": "start again",
        "restarts": "starts again",
        "restore": "repair; put back",
        "similar": "almost the same",
        "solve": "find the solution",
        "solves": "finds the solution",
        "still": "(remove) or 'continue to'",
        "terminate": "stop",
        "terminates": "stops",
        "vary": "change",
        "varies": "changes",
        "yet": "at this time; but",
        "by means of": "with",
        "old": "used; before (or give the version)",
        "leave": "keep; go out of",
        "leaves": "keeps; goes out of",
        "define": "give; set",
        "defines": "gives; sets",
        "secure": "safe",
        "relate": "be related",
        "valid": "correct; applicable",
        "invalid": "incorrect; not applicable",
        "skip": "do not do",
        "skips": "does not do",
        "obtain": "get",
        "utilizing": "use",
        "using": "use; with",
    }
)

# Words that are frequent in real documentation of software projects and that the dictionary
# does not approve.
AVOID.update(
    {
        "both": "the two",
        "later": "subsequent; then; after",
        "now": "at this time",
        "any": "(remove); each; all",
        "original": "initial",
        "final": "last",
        "instead": "as an alternative",
        "including": "with; and",
        "otherwise": "if not",
        "either": "one of the two",
        "neither": "not one of the two",
        "nor": "and not",
        "another": "a different; one more",
        "except": "but not",
        "whose": "of which",
        "take": "get; remove; continue for (time)",
        "takes": "gets; removes; continues for (time)",
        "separate": "different; divide (verb)",
        "lost": "does not get; is not available",
        "lose": "not get; not keep",
        "loses": "does not get; does not keep",
        "duration": "time",
        "well": "correctly",
        "even": "(remove)",
        "past": "after; through",
        "exact": "accurate",
        "exactly": "accurately",
        "successful": "correct; satisfactory",
        "visible": "can see",
        "least": "minimum",
        "limited": "small; with a limit",
        "distinct": "different",
        "concurrently": "at the same time",
        "incompatible": "not compatible",
        "repeated": "again",
        "comparison": "compare (verb)",
        "usage": "use",
        "immediate": "immediately",
        "affect": "have an effect on",
        "affects": "has an effect on",
        "aware": "know",
        "enforce": "apply (a limit); make sure that ... (not 'obey': the subject changes)",
        "enforces": "applies; makes sure that ...",
        "deliver": "send; supply",
        "delivers": "sends; supplies",
        "inspect": "examine",
        "review": "examine",
        "stage": "step",
        "reverse": "opposite",
        "failed": "unsatisfactory; did not ...",
        "failure": "if ... not; (or a technical noun)",
        "warn": "tell",
        "warns": "tells",
        "real": "correct",
        "gap": "space; interval",
        "fine": "small; satisfactory",
        "alternatively": "as an alternative",
        "protect": "keep safe; prevent damage to",
        "protects": "keeps safe",
        "earlier": "before",
        "older": "before (or give the version)",
    }
)

# Approved in one part of speech or one meaning only. Flagged where the pattern shows the other use.
RESTRICTED_VERB_USE = {
    "check": "CHECK is a noun: 'Do a check of ...' or 'Make sure that ...'",
    "test": "TEST is a noun: 'Do a test of ...'",
    "work": "WORK is a noun: use 'operate' for the verb",
    "damage": "DAMAGE is a noun: 'cause damage to ...'",
    "note": "NOTE is not approved as a verb: use 'record', or give the fact",
    "see": "SEE is only for the eyes: use 'refer to' for a reference",
    "follow": "FOLLOW means 'come after': use 'obey' for instructions",
    "return": "'return' is not approved: declare it as a "
    "technical verb for functions, or use 'give' / 'go back'",
    "run": "'run' is not approved: use 'start', 'do' "
    "or 'operate', or declare it as a technical verb",
    "call": "'call' is not approved: declare it as a technical verb for functions",
}
BRITISH = {
    "behaviour": "behavior",
    "colour": "color",
    "favour": "favor",
    "honour": "honor",
    "neighbour": "neighbor",
    "centre": "center",
    "metre": "meter",
    "grey": "gray",
    "artefact": "artifact",
    "catalogue": "catalog",
    "programme": "program",
    "cancelled": "canceled",
    "cancelling": "canceling",
    "labelled": "labeled",
    "modelled": "modeled",
    "travelled": "traveled",
    "licence": "license",
    "defence": "defense",
    "analyse": "analyze",
    "analysed": "analyzed",
    "organise": "organize",
    "organised": "organized",
    "recognise": "recognize",
    "recognised": "recognized",
    "initialise": "initialize",
    "initialised": "initialized",
    "serialise": "serialize",
    "serialised": "serialized",
    "normalise": "normalize",
    "normalised": "normalized",
    "optimise": "optimize",
    "optimised": "optimized",
    "customise": "customize",
    "customised": "customized",
    "synchronise": "synchronize",
    "synchronised": "synchronized",
    "authorise": "authorize",
    "authorised": "authorized",
    "minimise": "minimize",
    "maximise": "maximize",
    "prioritise": "prioritize",
    "summarise": "summarize",
    "initialisation": "initialization",
    "serialisation": "serialization",
    "authorisation": "authorization",
    "organisation": "organization",
    "optimisation": "optimization",
    "synchronisation": "synchronization",
}
LATIN = re.compile(r"\b(e\.g\.|i\.e\.|etc\.|et al\.|viz\.|cf\.|vs\.?)(?=\W|$)", re.I)
CONTRACTION = re.compile(
    r"\b[A-Za-z]+(?:n['\u2019]t|['\u2019](?:re|ve|ll|d|m))\b"
    r"|\b(?:it|that|there|here|what|who|where|how|let|he|she)['\u2019]s\b",
    re.I,
)
IRREGULAR = (
    "been done made sent set kept held read written given "
    "taken shown known found built left lost put run seen "
    "told sold bought brought caught chosen drawn driven "
    "forgotten gotten got hidden thrown broken begun bound "
    "cut shut hit met paid spent torn worn withdrawn "
    "overridden rewritten reset understood gone come become "
    "fed led meant heard hung laid lain risen spoken stolen "
    "sworn woken frozen bitten beaten dealt dug felt "
    "fought grown swept taught thought won wound"
).split()
PARTICIPLE = r"(?:[a-z]+(?:ed|en)|" + "|".join(IRREGULAR) + r")"
ADVERB = (
    r"(?:\s+(?:not|never|always|also|only|then|still|already|usually|automatically|immediately))?"
)
PERFECT = re.compile(r"\b(has|have|had|having)" + ADVERB + r"\s+" + PARTICIPLE + r"\b", re.I)
PROGRESSIVE = re.compile(r"\b(is|are|was|were|am|be|been)" + ADVERB + r"\s+([a-z]+ing)\b", re.I)
MODAL_PASSIVE = re.compile(
    r"\b(can|cannot|must|will|could|should|may|might|would|shall|to)"
    + ADVERB
    + r"\s+be"
    + ADVERB
    + r"\s+"
    + PARTICIPLE
    + r"\b",
    re.I,
)
PASSIVE = re.compile(
    r"\b(is|are|was|were|being|gets|get|got)" + ADVERB + r"\s+(" + PARTICIPLE + r")\b(\s+by\b)?",
    re.I,
)
NOT_PARTICIPLE = set(
    "need speed feed seed indeed proceed exceed succeed embed bed red shed listen open often even "
    "seven eleven given driven token hidden sudden garden golden wooden broken spoken written "
    "kitchen screen green between then when taken children women men ten".split()
) - set("given driven hidden broken spoken written taken".split())
ING_OK = set(
    "during something nothing anything everything thing "
    "string ring bring king sing wing ping sibling "
    "spring ceiling morning evening missing remaining opening lighting routing servicing mating "
    "warning".split()
)
UNITS = set(
    "s ms us ns sec secs second seconds minute minutes min "
    "hour hours h day days week weeks kb mb gb tb kib mib "
    "gib tib b byte bytes bit bits kg g m cm mm km hz "
    "khz mhz ghz % percent px pt ms/op ns/op times x".split()
)
ABBREV = (
    "e.g.",
    "i.e.",
    "etc.",
    "vs.",
    "no.",
    "fig.",
    "approx.",
    "cf.",
    "al.",
    "inc.",
    "ltd.",
    "mr.",
    "ms.",
    "dr.",
)
CONDITION_START = set(
    "if when before after while until once unless during then also next finally first second third "
    "optionally otherwise alternatively to for in on with as at from by where".split()
)
IMPERATIVES = set(
    """add adjust apply assign attach build calculate call change choose clean clear click clone
close commit compare compile configure connect continue convert copy count create decrease
define delete deploy disable disconnect divide do download edit enable enter examine export
find get give go implement import include increase insert install join keep let limit load
lock log make measure merge move obey open operate pass press prevent print pull push put
read record refer register reject release remove repeat replace reset restart return run
save search see select send set show sort specify start stop store subscribe supply tell
test try type uninstall unlock update upgrade upload use validate verify wait write ensure
check note monitor replace restore rotate route reuse wrap handle provide verify confirm
rename unpack extract mount unmount pin tag bump""".split()
)

NUMBER_WORDS = set(
    "zero one two three four five six seven eight nine ten eleven twelve twenty thirty forty fifty "
    "sixty hundred thousand million first second third once twice".split()
)
BASIC = (
    set("am is are was were be".split())
    | NUMBER_WORDS
    | {u for u in UNITS if u.isalpha() and len(u) > 2}
)

CODE_EXT = {
    ".go": "slash",
    ".rs": "slash",
    ".ts": "slash",
    ".tsx": "slash",
    ".js": "slash",
    ".jsx": "slash",
    ".java": "slash",
    ".kt": "slash",
    ".c": "slash",
    ".h": "slash",
    ".cc": "slash",
    ".cpp": "slash",
    ".hpp": "slash",
    ".cs": "slash",
    ".swift": "slash",
    ".scala": "slash",
    ".proto": "slash",
    ".py": "python",
    ".sh": "hash",
    ".rb": "hash",
    ".yaml": "hash",
    ".yml": "hash",
    ".toml": "hash",
}
DIRECTIVE = re.compile(
    r"^\s*(go:|nolint|\+build|eslint|prettier|ts-|@ts-|noqa|type:|pylint|mypy|fmt:|clippy|"
    r"TODO|FIXME|XXX|SPDX|Copyright|Licensed|Code generated|#!|!|\+k8s|\+kubebuilder"
    r"|region|endregion)",
    re.I,
)


class Block:
    def __init__(self, kind, text, line, ordered=False, label=None):
        self.kind, self.text, self.line, self.ordered, self.label = kind, text, line, ordered, label


# ---------------------------------------------------------------- input ----


def markdown_blocks(text, first_line=1):
    blocks = []
    lines = text.split("\n")
    i, n = 0, len(lines)
    if lines and lines[0].strip() == "---":  # front matter
        j = 1
        while j < n and lines[j].strip() != "---":
            j += 1
        i = j + 1
    para, para_line = [], 0
    fence = None

    def flush():
        nonlocal para
        if para:
            blocks.append(classify(" ".join(s.strip() for s in para), first_line + para_line))
            para = []

    def classify(body, line, kind="para", ordered=False):
        m = re.match(
            r"^\s*(?:>\s*)?(?:\[!(NOTE|TIP|IMPORTANT|WARNING|CAUTION)\]|\*{0,2}(Note|Warning|Caution|Danger|"
            r"Important|Tip|Attention|Notice)\*{0,2}\s*:\*{0,2})\s*",
            body,
            re.I,
        )
        if m:
            label = (m.group(1) or m.group(2)).lower()
            return Block(
                "note" if label in ("note", "tip") else "safety",
                body[m.end() :],
                line,
                ordered,
                label,
            )
        return Block(kind, body, line, ordered)

    while i < n:
        line = lines[i]
        stripped = line.strip()
        if fence:
            if stripped.startswith(fence):
                fence = None
            i += 1
            continue
        m = re.match(r"^\s*(```+|~~~+)", line)
        if m:
            flush()
            fence = m.group(1)[:3]
            i += 1
            continue
        if stripped.startswith("<!--"):
            flush()
            while i < n and "-->" not in lines[i]:
                i += 1
            i += 1
            continue
        if not stripped:
            flush()
            i += 1
            continue
        if re.match(r"^\s{0,3}#{1,6}\s", line):
            flush()
            blocks.append(
                Block("heading", re.sub(r"^\s*#+\s*|\s*#*\s*$", "", line), first_line + i)
            )
            i += 1
            continue
        if (
            i + 1 < n
            and re.match(r"^\s*(=+|-+)\s*$", lines[i + 1])
            and not para
            and not stripped.startswith(("-", "|"))
        ):
            blocks.append(Block("heading", stripped, first_line + i))
            i += 2
            continue
        if stripped.startswith("|") or (
            i + 1 < n and re.match(r"^\s*\|?\s*:?-{3,}", lines[i + 1]) and "|" in line
        ):
            flush()
            if not re.match(r"^\s*\|?[\s:|-]+\|?\s*$", line):
                for cell in stripped.strip("|").split("|"):
                    if cell.strip():
                        blocks.append(Block("cell", cell.strip(), first_line + i))
            i += 1
            continue
        m = re.match(r"^(\s*)(?:([-*+])|(\d+)[.)])\s+(.*)$", line)
        if m:
            flush()
            body, start = [m.group(4)], i
            i += 1
            while (
                i < n
                and lines[i].strip()
                and not re.match(r"^\s*(?:[-*+]|\d+[.)])\s+", lines[i])
                and not re.match(r"^\s*(```|~~~)", lines[i])
            ):
                body.append(lines[i].strip())
                i += 1
            item = classify(
                re.sub(r"^\[[ xX]\]\s*", "", " ".join(body)),
                first_line + start,
                "item",
                bool(m.group(3)),
            )
            blocks.append(item)
            continue
        if stripped.startswith(">"):
            line = re.sub(r"^\s*>\s?", "", line)
            stripped = line.strip()
            if not stripped:
                flush()
                i += 1
                continue
        if not para:
            para_line = i
        para.append(line)
        i += 1
    flush()
    return blocks


def comment_groups(text, style):
    """Yield (first_line, text) for each documentation comment of a source file."""
    lines = text.split("\n")
    if style == "python":
        try:
            tree = ast.parse(text)
        except SyntaxError:
            tree = None
        if tree is not None:
            for node in ast.walk(tree):
                if isinstance(
                    node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
                ):
                    doc = ast.get_docstring(node, clean=True)
                    if doc and node.body and isinstance(node.body[0], ast.Expr):
                        yield node.body[0].lineno, doc
        group, start = [], 0
        try:
            tokens = list(tokenize.generate_tokens(io.StringIO(text).readline))
        except (tokenize.TokenError, IndentationError, SyntaxError):
            tokens = []
        for tok in tokens:
            if tok.type == tokenize.COMMENT:
                body = tok.string.lstrip("#")
                if DIRECTIVE.match(body):
                    continue
                if group and tok.start[0] != start + len(group):
                    yield start, "\n".join(group)
                    group = []
                if not group:
                    start = tok.start[0]
                group.append(body[1:] if body.startswith(" ") else body)
        if group:
            yield start, "\n".join(group)
        return
    marker = "#" if style == "hash" else "//"
    group, start, i, n = [], 0, 0, len(lines)

    def emit():
        nonlocal group
        if group:
            joined = "\n".join(group)
            if not re.search(r"Copyright|Licensed under|SPDX-License|DO NOT EDIT", joined):
                yield_list.append((start, joined))
            group = []

    yield_list = []
    while i < n:
        s = lines[i].strip()
        if style == "slash" and s.startswith("/*"):
            emit()
            start, body = i + 1, []
            while i < n:
                piece = lines[i]
                done = "*/" in piece
                piece = re.sub(r"^\s*/?\*+!?/?\s?|\*/\s*$", "", piece)
                body.append(piece)
                i += 1
                if done:
                    break
            group = body
            emit()
            continue
        if s.startswith(marker) and not (style == "hash" and s.startswith("#!")):
            body = s[len(marker) :].lstrip("/!")
            if DIRECTIVE.match(body):
                emit()
            else:
                if not group:
                    start = i + 1
                group.append(body[1:] if body.startswith(" ") else body)
        else:
            emit()
        i += 1
    emit()
    yield from yield_list


def comment_blocks(text, style):
    blocks = []
    for line, body in comment_groups(text, style):
        # In doc comments an indented line is code (godoc, rustdoc, docstring examples).
        kept = []
        for raw in body.split("\n"):
            stripped = raw.strip()
            if stripped.startswith((">>>", "...")):
                kept.append("")
            elif style == "python" and raw[:1].isspace():
                # Sections of a docstring: "    name: text" and continuation lines are text,
                # not code.
                m = re.match(r"^[*\w.]+(?: \([^)]*\))?:\s+(.*)$", stripped)
                if m:
                    kept.append("")
                    kept.append("- " + m.group(1))
                else:
                    kept.append(
                        "  " + stripped if kept and kept[-1].startswith(("- ", "  ")) else stripped
                    )
            elif raw.startswith(("\t", "  ")) and not re.match(r"^\s+(?:[-*+•]|\d+[.)])\s", raw):
                kept.append("")  # an indented line of a doc comment is code (godoc, rustdoc)
            elif style == "python" and re.match(r"^[A-Z][A-Za-z ]{2,20}:$", stripped):
                kept.append("")  # a section name: Args:, Returns:, Raises:
            else:
                kept.append(raw)
        blocks.extend(markdown_blocks("\n".join(kept), line))
    return blocks


# ------------------------------------------------------------- analysis ----


def simplify(text):
    """Replace code, links and quoted text by one-word placeholders (rule 8.6)."""
    text = re.sub(r"!\[[^\]]*\]\([^)]*\)", " ", text)
    text = re.sub(r"``[^`]+``|`[^`]+`", " CODE ", text)
    text = re.sub(
        r"\[([^\]]+)\]\([^)]*\)",
        lambda m: " LINK " if "`" in m.group(1) or "CODE" in m.group(1) else m.group(1),
        text,
    )
    text = re.sub(r"\[([^\]]+)\]\[[^\]]*\]", r"\1", text)
    text = re.sub(r"<https?://[^>]+>|https?://\S+", " URL ", text)
    text = re.sub(r"<[^>]+>", " ", text)
    text = re.sub(r"“[^”]{1,200}”|\"[^\"]{1,200}\"", " QUOTE ", text)
    text = re.sub(r"(\*\*|__)(.+?)\1", r"\2", text)
    text = re.sub(r"(?<!\w)[*_](\S.*?\S|\S)[*_](?!\w)", r"\1", text)
    return re.sub(r"\s+", " ", text).strip()


def split_sentences(text):
    out, start, i, n = [], 0, 0, len(text)
    while i < n:
        ch = text[i]
        if ch in ".!?" or (ch == ":" and i == n - 1):
            j = i + 1
            while j < n and text[j] in ".!?)\"'”":
                j += 1
            end = j >= n or text[j].isspace()
            if end and ch == ".":
                word = text[start:j].split()[-1].lower() if text[start:j].split() else ""
                if word in ABBREV or re.match(r"^[a-z]\.$", word):
                    end = False
                elif j < n:
                    rest = text[j:].lstrip()
                    if rest and rest[0].islower():
                        end = False
            if end:
                s = text[start:j].strip()
                if s:
                    out.append(s)
                start = j
            i = j
            continue
        i += 1
    tail = text[start:].strip()
    if tail:
        out.append(tail)
    return out


def split_parentheses(sentence):
    """Text in parentheses is one word of the sentence and a sentence of its own (rule 8.5)."""
    inner = []

    def repl(m):
        body = m.group(1).strip()
        if len(body.split()) > 1:
            inner.append(body)
        return " PAREN "

    outer = re.sub(r"\(([^()]*)\)", repl, sentence)
    return outer, inner


def words(sentence):
    tokens = [t for t in re.split(r"\s+", sentence) if re.search(r"[A-Za-z0-9]", t)]
    out, i = [], 0
    while i < len(tokens):
        t = tokens[i]
        core = t.strip(".,:;!?()[]{}'\"\u201c\u201d\u2018\u2019")
        if (
            re.match(r"^[\d.,+\-~≈]+$", core)
            and i + 1 < len(tokens)
            and tokens[i + 1].strip(".,:;!?()").lower() in UNITS
        ):
            out.append(core + " " + tokens[i + 1].strip(".,:;!?()"))
            i += 2
            continue
        out.append(core)
        i += 1
    return out


class Checker:
    def __init__(self, args):
        self.args = args
        self.term_words, self.term_verbs, self.term_avoid = set(), set(), {}
        paths = []
        starter = os.path.join(HERE, "ste_software_terms.txt")
        if not args.no_starter and os.path.exists(starter):
            paths.append(starter)
        paths.extend(args.terms or [])
        for p in paths:
            self.load_terms(p)
        self.imperatives = set(IMPERATIVES) | self.term_verbs
        self.findings = []
        self.stats = {"sentences": 0, "procedural": 0, "descriptive": 0, "words": 0}
        self.code_names = set()

    def load_terms(self, path):
        section = "nouns"
        with open(path, encoding="utf-8") as f:
            for raw in f:
                line = raw.split("#", 1)[0].strip()
                if not line:
                    continue
                m = re.match(r"^\[(\w+)\]$", line)
                if m:
                    section = m.group(1).lower()
                    continue
                if section == "avoid" and "=" in line:
                    bad, good = [x.strip() for x in line.split("=", 1)]
                    self.term_avoid[bad.lower()] = good
                elif section == "verbs":
                    v = line.lower()
                    self.term_verbs.add(v)
                    self.term_words.update(
                        {
                            v,
                            v + "s",
                            v + "es",
                            v + "d",
                            v + "ed",
                            re.sub(r"y$", "ies", v),
                            re.sub(r"y$", "ied", v),
                            re.sub(r"e$", "", v) + "ed",
                        }
                    )
                    if re.search(r"[^aeiou][aeiou][^aeiouwxy]$", v):
                        self.term_words.add(v + v[-1] + "ed")
                else:
                    for w in re.split(r"[\s/]+", line.lower()):
                        w = w.strip(".,()")
                        if w:
                            self.term_words.update({w, w + "s", w + "es", re.sub(r"y$", "ies", w)})

    def add(self, path, line, level, rule, message, excerpt=""):
        self.findings.append(
            {
                "file": path,
                "line": line,
                "level": level,
                "rule": rule,
                "message": message,
                "text": excerpt[:110],
            }
        )

    # -- vocabulary --
    def word_status(self, w):
        lw = w.lower()
        if lw in self.term_words:
            return "term", None
        if lw in BASIC:
            return "ok", None
        if lw in AVOID:
            return "avoid", AVOID[lw]
        return "ok", None

    def check_sentence(self, path, block, sentence, procedural, limit, in_parens=False):
        ws = words(sentence)
        count = len(ws)
        line = block.line
        self.stats["words"] += count
        if count > limit:
            kind = "procedural" if limit == PROC_MAX else "descriptive"
            rule = "5.1" if limit == PROC_MAX else "6.3"
            self.add(
                path,
                line,
                "E",
                rule,
                f"sentence has {count} words (maximum {limit}, {kind})",
                sentence,
            )
        low = " " + sentence.lower() + " "
        for m in CONTRACTION.finditer(sentence):
            self.add(
                path,
                line,
                "E",
                "4.2",
                f"contraction '{m.group(0)}': write the words in full",
                sentence,
            )
        if ";" in sentence:
            self.add(path, line, "E", "8.1", "semicolon: write two sentences", sentence)
        for m in LATIN.finditer(sentence):
            self.add(
                path,
                line,
                "R",
                "GR-6",
                f"Latin abbreviation '{m.group(0)}': write 'for example', 'that is', or remove it",
                sentence,
            )
        for m in MODAL_PASSIVE.finditer(sentence):
            self.add(
                path,
                line,
                "E",
                "3.4",
                f"'{m.group(0)}': complex verb construction; name who or what does the action",
                sentence,
            )
        for m in PERFECT.finditer(sentence):
            if m.group(0).split()[-1].lower() in NOT_PARTICIPLE or m.group(1).lower() == "having":
                continue
            self.add(
                path,
                line,
                "E",
                "3.2",
                f"'{m.group(0)}': perfect tense; use the simple past or the simple present",
                sentence,
            )
        for m in PROGRESSIVE.finditer(sentence):
            if m.group(2).lower() in ING_OK:
                continue
            self.add(
                path,
                line,
                "E",
                "3.2",
                f"'{m.group(0)}': progressive tense; use the simple present",
                sentence,
            )
        for m in PASSIVE.finditer(sentence):
            part = m.group(2).lower()
            if part in NOT_PARTICIPLE or MODAL_PASSIVE.search(
                sentence[max(0, m.start() - 12) : m.end()]
            ):
                continue
            if m.group(3):
                self.add(
                    path,
                    line,
                    "E",
                    "3.6",
                    f"'{m.group(0).strip()} ...': passive voice "
                    "with its agent; make the agent the subject",
                    sentence,
                )
            elif m.group(1).lower() in ("gets", "get", "got", "being"):
                self.add(
                    path,
                    line,
                    "E",
                    "3.6",
                    f"'{m.group(0)}': passive voice; make the agent the subject",
                    sentence,
                )
            else:
                self.add(
                    path,
                    line,
                    "R",
                    "3.6",
                    f"'{m.group(0)}': passive voice, or a condition "
                    "(rule 3.3)? If something does this action, name it",
                    sentence,
                )
        tokens = [
            w
            for w in ws
            if w not in ("CODE", "LINK", "URL", "QUOTE", "PAREN") and not self.is_code_name(w)
        ]
        plain = [re.sub(r"^[^A-Za-z]+|[^A-Za-z]+$", "", t) for t in tokens]
        in_phrase = set()
        for phrase, alt in list(AVOID.items()) + list(self.term_avoid.items()):
            if " " in phrase and " " + phrase + " " in re.sub(r"[.,:;!?()\[\]\"']", " ", low):
                self.add(path, line, "E", "1.1", f"'{phrase}' is not approved: {alt}", sentence)
                in_phrase.update(phrase.split())
        for pos, w in enumerate(plain):
            if (
                not w
                or not re.match(r"^[A-Za-z][A-Za-z'\u2019\-]*$", w)
                or CONTRACTION.fullmatch(w)
            ):
                continue
            lw = w.lower()
            if lw in in_phrase:
                continue
            if lw in self.term_avoid:
                self.add(
                    path,
                    line,
                    "E",
                    "1.11",
                    f"'{w}': the term list says to use '{self.term_avoid[lw]}'",
                    sentence,
                )
                continue
            if lw in BRITISH:
                self.add(
                    path,
                    line,
                    "E",
                    "1.14",
                    f"'{w}': use American English spelling '{BRITISH[lw]}'",
                    sentence,
                )
            proper = (pos > 0 and w[0].isupper() and not w.isupper() and lw not in AVOID) or bool(
                re.search(r"[a-z][A-Z]", w)
            )
            acronym = w.isupper() and len(w) > 1
            parts = [p for p in re.split(r"[-/]", lw) if p]
            statuses = (
                [self.word_status(p) for p in parts] if len(parts) > 1 else [self.word_status(lw)]
            )
            if len(statuses) == 1:
                status, alt = statuses[0]
            else:  # a hyphenated group
                status, alt = "ok", None
            if (
                lw.endswith("ing")
                and len(lw) > 4
                and lw not in ING_OK
                and status != "term"
                and not proper
            ):
                self.add(
                    path,
                    line,
                    "R",
                    "3.5",
                    f"'{w}': an -ing form is permitted only as a technical "
                    "noun or in one (then add it to the term list)",
                    sentence,
                )
            if status == "avoid" and not acronym and not (proper and lw not in AVOID):
                self.add(path, line, "E", "1.1", f"'{w}' is not approved: {alt}", sentence)
        # words used as the wrong part of speech
        first = self.first_action_word(plain)
        for w in {p.lower() for p in plain if p}:
            if w in RESTRICTED_VERB_USE and w not in self.term_verbs:
                pattern = (
                    r"(?:^|\bto |\bmust |\bcan |\bwill |\band |\bthen |\bnot |\byou |, )"
                    + re.escape(w)
                    + r"\b(?! of\b)"
                )
                if (first == w and w not in ("return",)) or re.search(pattern, sentence.lower()):
                    if w in ("return", "run", "call") and self.word_status(w)[0] == "term":
                        continue
                    self.add(path, line, "R", "1.2", RESTRICTED_VERB_USE[w], sentence)
        if re.search(r"\b(above|below)\s+\d", low):
            self.add(
                path,
                line,
                "R",
                "9.2",
                "'above'/'below' are for position: use 'more than'/'less than' for limits",
                sentence,
            )
        if re.search(r"\bmake sure\b(?!\s+that)\s+(?:the|a|an|your|all|each|it|you)\b", low):
            self.add(path, line, "R", "GR-1", "keep 'that' after 'make sure'", sentence)
        if procedural:
            if re.search(r"\byou (must|should|need to|have to)\b", low):
                self.add(
                    path,
                    line,
                    "R",
                    "5.3",
                    "write the instruction as a command (no 'you must' / 'you should')",
                    sentence,
                )
            if first and first in self.imperatives:
                for m in re.finditer(
                    r"(?:,\s*(?:and\s+)?(?:then\s+)?|\s+and\s+(?:then\s+)?|\s+then\s+)([a-z]+)\b",
                    sentence.lower(),
                ):
                    w2 = m.group(1)
                    if (
                        w2 in self.imperatives
                        and w2 != first
                        and w2
                        not in (
                            "set",
                            "use",
                            "open",
                            "close",
                            "clean",
                            "record",
                            "test",
                            "check",
                            "start",
                            "stop",
                        )
                    ) or (
                        w2 in self.imperatives
                        and w2 != first
                        and re.search(
                            r"\b" + w2 + r"\s+(the|a|an|your|it|this|that|all|each)\b",
                            sentence.lower(),
                        )
                    ):
                        self.add(
                            path,
                            line,
                            "R",
                            "5.2",
                            "two instructions in one sentence "
                            f"('{first} ... {w2}')? One instruction "
                            "for each sentence, unless the actions occur at the same time",
                            sentence,
                        )
                        break
        return count

    def is_code_name(self, w):
        """In a source file, a word that is a name in the code counts as quoted text (rule 8.6)."""
        core = re.sub(r"['\u2019]s$", "", w.strip(".,:;!?()[]"))
        if core not in self.code_names:
            return False
        if re.search(r"[A-Z_0-9.]", core):
            return True
        return core.lower() not in AVOID and len(core) <= 4

    def first_action_word(self, plain):
        ws = [p.lower() for p in plain if p]
        if not ws:
            return None
        if ws[0] in ("do", "please") and len(ws) > 2 and ws[1] == "not":
            return "do"
        if ws[0] in CONDITION_START:
            return None
        return ws[0]

    def is_procedural(self, block, sentence):
        if self.args.kind == "procedural":
            return True
        if self.args.kind == "descriptive":
            return False
        if block.kind == "safety":
            return True
        if block.kind == "note" or block.kind in ("heading", "cell"):
            return False
        outer = split_parentheses(sentence)[0]
        ws = [re.sub(r"^[^A-Za-z]+|[^A-Za-z]+$", "", w).lower() for w in words(outer)]
        ws = [w for w in ws if w]
        if not ws:
            return False
        if ws[0] in CONDITION_START and "," in outer:
            after = outer.split(",", 1)[1]
            ws2 = [re.sub(r"^[^A-Za-z]+|[^A-Za-z]+$", "", w).lower() for w in words(after)]
            ws2 = [w for w in ws2 if w]
            if (
                ws2
                and (ws2[0] in self.imperatives or ws2[:2] == ["do", "not"])
                and ws2[0] not in ("the", "a", "an")
            ):
                return True
        if ws[:2] == ["do", "not"] or ws[:2] == ["make", "sure"]:
            return True
        if ws[0] in self.imperatives and (
            len(ws) == 1 or ws[1] not in ("is", "are", "was", "were", "has", "of")
        ):
            return True
        return (
            block.kind == "item"
            and block.ordered
            and ws[0] not in ("the", "a", "an", "this", "it", "you")
        )

    def check_blocks(self, path, blocks):
        for block in blocks:
            text = simplify(block.text)
            if not text:
                continue
            if block.kind == "heading":
                self.check_words_only(path, block, text)
                continue
            sentences = split_sentences(text)
            if block.kind == "para" and len(sentences) > PARA_MAX:
                self.add(
                    path,
                    block.line,
                    "E",
                    "6.6",
                    f"paragraph has {len(sentences)} sentences (maximum {PARA_MAX})",
                    text,
                )
            if block.kind == "item":
                if re.search(r"[,;]$", text):
                    self.add(
                        path,
                        block.line,
                        "E",
                        "4.3",
                        "list item ends with a comma or semicolon",
                        text,
                    )
                if text[:1].islower() and not self.is_code_name(text.split()[0]):
                    self.add(
                        path,
                        block.line,
                        "R",
                        "4.3",
                        "start each list item with an uppercase letter",
                        text,
                    )
            for idx, sentence in enumerate(sentences):
                procedural = self.is_procedural(block, sentence)
                limit = PROC_MAX if procedural else DESC_MAX
                self.stats["sentences"] += 1
                self.stats["procedural" if procedural else "descriptive"] += 1
                outer, inner = split_parentheses(sentence)
                self.check_sentence(path, block, outer, procedural, limit)
                for part in inner:
                    self.check_sentence(path, block, part, procedural, limit, in_parens=True)
                if block.kind == "safety" and idx == 0:
                    ws = [w.lower().strip(".,:") for w in words(outer)]
                    ok = ws and (
                        ws[0] in self.imperatives
                        or ws[0] in CONDITION_START
                        or ws[:2] == ["do", "not"]
                    )
                    if not ok:
                        self.add(
                            path,
                            block.line,
                            "R",
                            "7.2",
                            "start a safety instruction with a command "
                            "or a condition, then give the risk",
                            sentence,
                        )
                if block.kind == "note" and procedural:
                    self.add(
                        path,
                        block.line,
                        "R",
                        "5.5",
                        "a note gives information only: move the instruction into a step",
                        sentence,
                    )

    def check_words_only(self, path, block, text):
        for w in words(text):
            lw = re.sub(r"^[^A-Za-z]+|[^A-Za-z]+$", "", w).lower()
            if lw in BRITISH:
                self.add(
                    path,
                    block.line,
                    "E",
                    "1.14",
                    f"'{w}': use American English spelling '{BRITISH[lw]}'",
                    text,
                )
            if lw in self.term_avoid:
                self.add(
                    path,
                    block.line,
                    "E",
                    "1.11",
                    f"'{w}': the term list says to use '{self.term_avoid[lw]}'",
                    text,
                )

    def check_file(self, path):
        with open(path, encoding="utf-8", errors="replace") as f:
            text = f.read()
        ext = os.path.splitext(path)[1].lower()
        style = CODE_EXT.get(ext)
        self.code_names = set()
        if style:
            code = "\n".join(
                ln for ln in text.split("\n") if not ln.strip().startswith(("//", "#", "*", "/*"))
            )
            self.code_names = set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", code))
        blocks = comment_blocks(text, style) if style else markdown_blocks(text)
        self.check_blocks(path, blocks)


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("files", nargs="+")
    parser.add_argument(
        "--terms",
        action="append",
        help="project term list (scripts/ste_software_terms.txt shows the format)",
    )
    parser.add_argument(
        "--no-starter", action="store_true", help="do not load the starter list of software terms"
    )
    parser.add_argument("--kind", choices=("auto", "procedural", "descriptive"), default="auto")
    parser.add_argument("--json", help="write the findings to this file as JSON")
    parser.add_argument("--quiet", action="store_true", help="print the summary only")
    args = parser.parse_args()
    for auto in (
        "ste-terms.txt",
        os.path.join("docs", "ste-terms.txt"),
        os.path.join(".ste", "terms.txt"),
    ):
        if not args.terms and os.path.exists(auto):
            args.terms = [auto]
    checker = Checker(args)
    for path in args.files:
        if os.path.isdir(path):
            continue
        checker.check_file(path)
    findings = sorted(checker.findings, key=lambda f: (f["file"], f["line"], f["rule"]))
    errors = [f for f in findings if f["level"] == "E"]
    reviews = [f for f in findings if f["level"] == "R"]
    if not args.quiet:
        for f in findings:
            where = f"{f['file']}:{f['line']}"
            print(f"{where}: {f['level']} {f['rule']} {f['message']}\n    | {f['text']}")
    by_rule = {}
    for f in findings:
        key = "{} {}".format(f["level"], f["rule"])
        by_rule[key] = by_rule.get(key, 0) + 1
    s = checker.stats
    print(
        f"\nSummary: {s['sentences']} sentences ({s['procedural']} procedural, "
        f"{s['descriptive']} descriptive), {s['words']} words. "
        f"E: {len(errors)}, R: {len(reviews)}."
    )
    if by_rule:
        print("By rule: " + ", ".join(f"{k} x{v}" for k, v in sorted(by_rule.items())))
    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump(
                {
                    "stats": s,
                    "errors": len(errors),
                    "reviews": len(reviews),
                    "by_rule": by_rule,
                    "findings": findings,
                },
                f,
                indent=1,
            )
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
