#!/usr/bin/env python3
"""Decide whether a pull request diff is ready for review.

The check compares ``--base`` and ``--head``:

1. Line endings of a changed text file stay the same. A new file uses LF.
2. A Java or XML diff is a real edit. Formatting-only diffs, import reorders,
   and a large format sweep around a tiny edit fail.
3. New production Java (``src/main``) does not use a ``@Deprecated`` class, and
   PMD's performance rules do not fire on added lines.
4. The pull request closes an issue. An issue in a milestone sets the
   ``planned work`` label and does not fail the check.

Exit 0 when every check passes. Exit 1 when a check fails.
"""

from __future__ import annotations

import argparse
import difflib
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Iterable
from xml.etree import ElementTree

PMD_VERSION = "7.30.0"
PMD_SHA256 = "14fbf34dbcb51e895e27c33898cd6d7e9d028b1cc22ae23a5e8b100f7538446e"
PMD_URL = (
    "https://github.com/pmd/pmd/releases/download/"
    f"pmd_releases%2F{PMD_VERSION}/pmd-dist-{PMD_VERSION}-bin.zip"
)

# A diff this large, with far fewer code-token edits, is a reformat around a
# small edit. Presented lines count both the old and new side of a change.
NOISE_PRESENTED_LINES = 60
NOISE_TOKEN_FACTOR = 8

CODE_SUFFIXES = (".java", ".xml", ".xsl", ".xsd")
# GitHub closing keywords, then #123, owner/repo#123, or a GitHub issue/pull URL.
_CLOSING_REF = re.compile(
    r"(?i)\b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s*:?\s+"
    r"(?:https://github\.com/(?P<url_owner>[A-Za-z0-9_.-]+)/(?P<url_repo>[A-Za-z0-9_.-]+)"
    r"/(?:issues|pull)/(?P<url_num>\d+)"
    r"|(?P<qual_owner>[A-Za-z0-9_.-]+)/(?P<qual_repo>[A-Za-z0-9_.-]+)#(?P<qual_num>\d+)"
    r"|#(?P<num>\d+))"
)
MAX_TEXT_BYTES = 2_000_000

RULESET = Path(__file__).resolve().parent.parent / "lint" / "review-readiness-pmd.xml"
PMD_HOME = Path.home() / ".cache" / "clickhouse-java" / f"pmd-bin-{PMD_VERSION}"

MODIFIERS = {
    "public",
    "protected",
    "private",
    "static",
    "final",
    "abstract",
    "sealed",
    "strictfp",
    "transient",
    "volatile",
    "synchronized",
    "native",
    "default",
    "transitive",
    "open",
}
TYPE_KEYWORDS = {"class", "interface", "enum", "record"}


@dataclass(frozen=True)
class Finding:
    check: str
    path: str
    message: str
    line: int | None = None


@dataclass(frozen=True)
class Token:
    kind: str
    text: str
    line: int


@dataclass(frozen=True)
class DeprecatedType:
    fqcn: str
    package: str
    simple: str
    top_level: bool


@dataclass
class DeprecatedIndex:
    types_by_fqcn: dict[str, DeprecatedType] = field(default_factory=dict)
    packages: set[str] = field(default_factory=set)

    def add_type(self, fqcn: str, package: str, simple: str, top_level: bool) -> None:
        if not simple.isidentifier() or simple[:1].isdigit():
            return
        if fqcn in self.types_by_fqcn:
            return
        self.types_by_fqcn[fqcn] = DeprecatedType(fqcn, package, simple, top_level)


@dataclass(frozen=True)
class FileSymbols:
    package: str | None
    package_deprecated: bool
    declared_simples: frozenset[str]
    declared_fqcns: frozenset[str]


@dataclass(frozen=True)
class Scope:
    symbols: FileSymbols
    explicit: dict[str, str]
    stars: frozenset[str]


@dataclass(frozen=True)
class IssueCheck:
    findings: list[Finding]
    planned_work: bool
    notes: list[str]


@dataclass(frozen=True)
class LinkedIssue:
    number: int
    is_pr: bool
    milestone_title: str | None
    milestone_open: bool


@dataclass(frozen=True)
class Change:
    status: str
    old_mode: str
    new_mode: str
    old_sha: str
    new_sha: str
    old_path: str
    new_path: str


def fail(message: str) -> None:
    print(f"::error::{message}", file=sys.stderr)
    raise SystemExit(2)


def run_git(repo: str, *args: str, check: bool = True) -> subprocess.CompletedProcess[bytes]:
    return subprocess.run(
        ["git", "-C", repo, *args],
        check=check,
        capture_output=True,
    )


def newline_kind(data: bytes) -> str:
    crlf = data.count(b"\r\n")
    rest = data.replace(b"\r\n", b"")
    kinds = []
    if crlf:
        kinds.append("CRLF")
    if rest.count(b"\n"):
        kinds.append("LF")
    if rest.count(b"\r"):
        kinds.append("CR")
    if not kinds:
        return "none"
    if len(kinds) > 1:
        return "mixed"
    return kinds[0]


def has_trailing_newline(data: bytes) -> bool:
    return bool(data) and data[-1:] in (b"\n", b"\r")


def normalized_newlines(data: bytes) -> bytes:
    return data.replace(b"\r\n", b"\n").replace(b"\r", b"\n")


def looks_binary(data: bytes) -> bool:
    return b"\0" in data[:8192]


def decode_text(data: bytes) -> str | None:
    try:
        return data.decode("utf-8")
    except UnicodeDecodeError:
        return None


def collapse_ws(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def tokenize(src: str) -> list[Token]:
    """Lex Java or XML well enough to ignore layout.

    Comments keep their words and drop their whitespace, so a reflowed comment
    matches the original. String contents stay exact.
    """
    tokens: list[Token] = []
    i = 0
    n = len(src)
    line = 1
    while i < n:
        start = i
        ch = src[i]
        if ch == "\n":
            line += 1
            i += 1
            continue
        if ch in " \t\r\f":
            i += 1
            continue
        if ch == "/" and i + 1 < n and src[i + 1] == "/":
            j = src.find("\n", i + 2)
            if j < 0:
                j = n
            tokens.append(Token("comment", collapse_ws(src[i + 2 : j]), line))
            i = j
            continue
        if ch == "/" and i + 1 < n and src[i + 1] == "*":
            start_line = line
            j = i + 2
            while j + 1 < n and not (src[j] == "*" and src[j + 1] == "/"):
                if src[j] == "\n":
                    line += 1
                j += 1
            body_end = j
            j = min(n, j + 2)
            tokens.append(Token("comment", collapse_ws(src[i + 2 : body_end]), start_line))
            i = j
            continue
        if ch == '"':
            token, i, line = _scan_string(src, i, line)
            tokens.append(token)
            continue
        if ch == "'":
            token, i, line = _scan_char(src, i, line)
            tokens.append(token)
            continue
        if _is_number_start(src, i):
            j = _scan_number(src, i)
            tokens.append(Token("number", src[i:j], line))
            i = j
            continue
        if _is_ident_start(ch):
            j = i + 1
            while j < n and _is_ident_part(src[j]):
                j += 1
            tokens.append(Token("ident", src[i:j], line))
            i = j
            continue
        tokens.append(Token("punct", ch, line))
        i += 1
        if i == start:
            i += 1
    return tokens


def _is_ident_start(ch: str) -> bool:
    return ch in "$_" or ch.isidentifier()


def _is_ident_part(ch: str) -> bool:
    return ch in "$_" or ch.isdigit() or ch.isidentifier()


def _is_number_start(src: str, i: int) -> bool:
    ch = src[i]
    if ch.isdigit():
        return True
    return ch == "." and i + 1 < len(src) and src[i + 1].isdigit()


def _scan_number(src: str, i: int) -> int:
    n = len(src)
    j = i
    if src[j : j + 2] in ("0x", "0X", "0b", "0B"):
        j += 2
        while j < n and (src[j].isdigit() or src[j] in "_abcdefABCDEF"):
            j += 1
    else:
        while j < n and (src[j].isdigit() or src[j] == "_"):
            j += 1
        if j < n and src[j] == ".":
            j += 1
            while j < n and (src[j].isdigit() or src[j] == "_"):
                j += 1
        if j < n and src[j] in "eE":
            k = j + 1
            if k < n and src[k] in "+-":
                k += 1
            if k < n and src[k].isdigit():
                j = k
                while j < n and (src[j].isdigit() or src[j] == "_"):
                    j += 1
    if j < n and src[j] in "fFdDlL":
        j += 1
    return max(j, i + 1)


def _scan_string(src: str, i: int, line: int) -> tuple[Token, int, int]:
    n = len(src)
    start_line = line
    triple = src.startswith('"""', i)
    qlen = 3 if triple else 1
    j = i + qlen
    while j < n:
        if src[j] == "\n":
            line += 1
            j += 1
            continue
        if src[j] == "\\":
            j += 2
            if j - 1 < n and src[j - 1] == "\n":
                line += 1
            continue
        if src.startswith('"""' if triple else '"', j):
            j += qlen
            break
        j += 1
    return Token("string", src[i:j], start_line), min(j, n), line


def _scan_char(src: str, i: int, line: int) -> tuple[Token, int, int]:
    n = len(src)
    j = i + 1
    if j < n and src[j] == "\\":
        j += 2
    elif j < n:
        j += 1
    if j < n and src[j] == "'":
        j += 1
    return Token("string", src[i:j], line), min(j, n), line


def change_size(before: list, after: list) -> int:
    matcher = difflib.SequenceMatcher(a=before, b=after, autojunk=False)
    size = 0
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag == "insert":
            size += j2 - j1
        elif tag == "delete":
            size += i2 - i1
        elif tag == "replace":
            size += (i2 - i1) + (j2 - j1)
    return size


def added_line_numbers(before: str | None, after: str) -> set[int]:
    if before is None:
        return set(range(1, len(after.splitlines()) + 1))
    added: set[int] = set()
    matcher = difflib.SequenceMatcher(
        a=before.splitlines(),
        b=after.splitlines(),
        autojunk=False,
    )
    for tag, _i1, _i2, j1, j2 in matcher.get_opcodes():
        if tag in ("insert", "replace"):
            added.update(range(j1 + 1, j2 + 1))
    return added


def _body_tokens(tokens: list[Token]) -> list[str]:
    body: list[str] = []
    i = 0
    while i < len(tokens):
        token = tokens[i]
        if token.kind == "ident" and token.text == "import":
            while i < len(tokens) and not (tokens[i].kind == "punct" and tokens[i].text == ";"):
                i += 1
            i += 1
            continue
        body.append(token.text)
        i += 1
    return body


def _import_lines(src: str) -> list[str]:
    lines = []
    for line in src.splitlines():
        stripped = line.strip()
        if stripped.startswith("import "):
            lines.append(re.sub(r"\s+", " ", stripped))
    return lines


def _non_import_lines(src: str) -> list[str]:
    return [line for line in src.splitlines() if not line.strip().startswith("import ")]


def is_code_path(path: str) -> bool:
    return path.endswith(CODE_SUFFIXES)


def is_main_java(path: str) -> bool:
    if not path.endswith(".java") or path.endswith("module-info.java"):
        return False
    parts = path.split("/")
    try:
        index = parts.index("src")
    except ValueError:
        return False
    return index + 1 < len(parts) and parts[index + 1] == "main"


def line_ending_findings(path: str, old: bytes | None, new: bytes | None) -> list[Finding]:
    if new is None or (old is not None and looks_binary(old)) or looks_binary(new):
        return []
    if len(new) > MAX_TEXT_BYTES or (old is not None and len(old) > MAX_TEXT_BYTES):
        return []
    new_kind = newline_kind(new)
    if old is None:
        if new_kind not in ("LF", "none"):
            return [
                Finding(
                    "Line endings",
                    path,
                    f"A new file must use LF line endings. This file uses {new_kind}.",
                )
            ]
        return []
    old_kind = newline_kind(old)
    if old_kind != new_kind:
        return [
            Finding(
                "Line endings",
                path,
                f"Line endings changed from {old_kind} to {new_kind}.",
            )
        ]
    if has_trailing_newline(old) != has_trailing_newline(new):
        change = "added" if has_trailing_newline(new) else "removed"
        return [Finding("Line endings", path, f"The trailing newline was {change}.")]
    if old != new and normalized_newlines(old) == normalized_newlines(new):
        return [
            Finding(
                "Line endings",
                path,
                "Line-ending bytes changed and the file text did not.",
            )
        ]
    return []


def reformat_findings(path: str, old: bytes | None, new: bytes | None) -> list[Finding]:
    if old is None or new is None or not is_code_path(path):
        return []
    if looks_binary(old) or looks_binary(new):
        return []
    if len(old) > MAX_TEXT_BYTES or len(new) > MAX_TEXT_BYTES:
        return []
    old_text = decode_text(normalized_newlines(old))
    new_text = decode_text(normalized_newlines(new))
    if old_text is None or new_text is None or old_text == new_text:
        return []
    old_body = _body_tokens(tokenize(old_text))
    new_body = _body_tokens(tokenize(new_text))
    if old_body == new_body:
        old_imports = _import_lines(old_text)
        new_imports = _import_lines(new_text)
        layout_changed = change_size(_non_import_lines(old_text), _non_import_lines(new_text)) > 0
        imports_reordered = old_imports != new_imports and sorted(old_imports) == sorted(new_imports)
        if layout_changed:
            return [
                Finding(
                    "Reformat",
                    path,
                    "Diff is formatting only. The code tokens are unchanged.",
                )
            ]
        if imports_reordered:
            return [
                Finding(
                    "Reformat",
                    path,
                    "Diff reorders imports and does not change the code.",
                )
            ]
        return []
    presented = change_size(old_text.splitlines(), new_text.splitlines())
    edits = change_size(old_body, new_body)
    if presented >= NOISE_PRESENTED_LINES and edits * NOISE_TOKEN_FACTOR < presented:
        return [
            Finding(
                "Reformat",
                path,
                "Diff is mostly formatting: "
                f"{presented} lines changed around {edits} code-token edits. "
                "Keep the diff to the real edit.",
            )
        ]
    return []


def _u2(data: bytes, i: int) -> tuple[int, int]:
    return int.from_bytes(data[i : i + 2], "big"), i + 2


def _u4(data: bytes, i: int) -> tuple[int, int]:
    return int.from_bytes(data[i : i + 4], "big"), i + 4


def class_binary_name_if_deprecated(data: bytes) -> str | None:
    """Return the binary name when the class file has a Deprecated attribute."""
    if len(data) < 10 or data[:4] != b"\xca\xfe\xba\xbe":
        return None
    i = 8
    count, i = _u2(data, i)
    cp: dict[int, tuple] = {}
    index = 1
    while index < count:
        tag = data[i]
        i += 1
        if tag == 1:
            length, i = _u2(data, i)
            cp[index] = ("utf8", data[i : i + length])
            i += length
            index += 1
        elif tag in (7, 8, 16, 19, 20):
            ref, i = _u2(data, i)
            cp[index] = ("ref", ref)
            index += 1
        elif tag in (3, 4):
            i += 4
            index += 1
        elif tag in (5, 6):
            i += 8
            index += 2
        elif tag in (9, 10, 11, 12, 17, 18):
            i += 4
            index += 1
        elif tag == 15:
            i += 3
            index += 1
        else:
            return None
    _access, i = _u2(data, i)
    this_class, i = _u2(data, i)
    _super, i = _u2(data, i)
    iface_count, i = _u2(data, i)
    i += 2 * iface_count
    i = _skip_members(data, i)
    i = _skip_members(data, i)
    attr_count, i = _u2(data, i)
    deprecated = False
    for _ in range(attr_count):
        name_index, i = _u2(data, i)
        length, i = _u4(data, i)
        name = cp.get(name_index)
        if name and name[0] == "utf8" and name[1] == b"Deprecated":
            deprecated = True
        i += length
    if not deprecated:
        return None
    class_ref = cp.get(this_class)
    if not class_ref or class_ref[0] != "ref":
        return None
    utf8 = cp.get(class_ref[1])
    if not utf8 or utf8[0] != "utf8":
        return None
    return utf8[1].decode("utf-8", "replace")


def _skip_members(data: bytes, i: int) -> int:
    count, i = _u2(data, i)
    for _ in range(count):
        i += 6
        attr_count, i = _u2(data, i)
        for _attr in range(attr_count):
            i += 2
            length, i = _u4(data, i)
            i += length
    return i


def _binary_to_type(binary: str) -> tuple[str, str, str, bool] | None:
    # Default-package classes, arrays, and package-info are not source type names.
    if "/" not in binary or binary.startswith("[") or binary.endswith("package-info"):
        return None
    outer = binary.split("$", 1)[0]
    package = outer.rsplit("/", 1)[0].replace("/", ".") if "/" in outer else ""
    fqcn = binary.replace("$", ".").replace("/", ".")
    simple = fqcn.rsplit(".", 1)[-1]
    if not simple.isidentifier() or simple[:1].isdigit():
        return None
    return fqcn, package, simple, "$" not in binary


def _scan_jmod(path: Path, index: DeprecatedIndex) -> None:
    try:
        archive = zipfile.ZipFile(path)
    except zipfile.BadZipFile:
        return
    with archive:
        for info in archive.infolist():
            name = info.filename
            if not name.startswith("classes/") or not name.endswith(".class"):
                continue
            if name.endswith("module-info.class"):
                continue
            try:
                binary = class_binary_name_if_deprecated(archive.read(info))
            except (IndexError, ValueError):
                continue
            if not binary:
                continue
            converted = _binary_to_type(binary)
            if converted:
                index.add_type(*converted)


@lru_cache(maxsize=1)
def jdk_deprecated_index(java_home: str) -> DeprecatedIndex:
    jmods = Path(java_home) / "jmods"
    if not jmods.is_dir():
        fail(f"JDK jmods directory not found at {jmods}. Set JAVA_HOME to a full JDK.")
    index = DeprecatedIndex()
    for path in sorted(jmods.glob("*.jmod")):
        _scan_jmod(path, index)
    if not index.types_by_fqcn:
        fail(f"No deprecated classes found in {jmods}.")
    return index


def java_home() -> str:
    env = os.environ.get("JAVA_HOME", "")
    if env and (Path(env) / "jmods").is_dir():
        return env
    proc = subprocess.run(
        ["java", "-XshowSettings:properties", "-version"],
        capture_output=True,
        text=True,
        check=False,
    )
    for line in proc.stderr.splitlines():
        if "java.home" in line and "=" in line:
            home = line.split("=", 1)[1].strip()
            if (Path(home) / "jmods").is_dir():
                return home
    fail("Set JAVA_HOME to a full JDK. The deprecated-class check reads its jmods.")
    return ""


def _skip_parens(tokens: list[Token], i: int) -> int:
    depth = 0
    while i < len(tokens):
        text = tokens[i].text
        if text == "(":
            depth += 1
        elif text == ")":
            depth -= 1
            if depth == 0:
                return i + 1
        i += 1
    return i


def scan_symbols(tokens: list[Token]) -> tuple[FileSymbols, list[tuple[str, tuple[str, ...]]]]:
    """Read the package, declared types, and class-level @Deprecated markers."""
    package: str | None = None
    package_deprecated = False
    pending = False
    pending_type: str | None = None
    paren = 0
    brace = 0
    type_stack: list[tuple[str, int]] = []
    declared: list[tuple[str, tuple[str, ...]]] = []
    deprecated: list[tuple[str, tuple[str, ...]]] = []
    i = 0
    while i < len(tokens):
        token = tokens[i]
        if token.kind == "comment":
            i += 1
            continue
        if token.text == "{":
            brace += 1
            if pending_type is not None and paren == 0:
                type_stack.append((pending_type, brace))
                pending_type = None
            i += 1
            continue
        if token.text == "}":
            brace -= 1
            while type_stack and type_stack[-1][1] > brace:
                type_stack.pop()
            i += 1
            continue
        if token.text == "(":
            paren += 1
            i += 1
            continue
        if token.text == ")":
            paren = max(0, paren - 1)
            i += 1
            continue
        if token.text == ";" and paren == 0:
            pending = False
            pending_type = None
            i += 1
            continue
        if token.kind == "punct" and token.text == "@":
            nxt = tokens[i + 1] if i + 1 < len(tokens) else None
            if nxt and nxt.text == "interface" and nxt.kind == "ident":
                name_token = tokens[i + 2] if i + 2 < len(tokens) else None
                if name_token and name_token.kind == "ident":
                    enclosing = tuple(name for name, _depth in type_stack)
                    declared.append((name_token.text, enclosing))
                    if pending:
                        deprecated.append((name_token.text, enclosing))
                    pending_type = name_token.text
                    pending = False
                    i += 3
                    continue
            # @Deprecated and @pkg.Deprecated stay pending across a following
            # qualified annotation such as @org.foo.Bar or @Outer.Inner.
            name, i = _read_dotted(tokens, i + 1)
            if i < len(tokens) and tokens[i].text == "(":
                i = _skip_parens(tokens, i)
            if name == "Deprecated" or name.endswith(".Deprecated"):
                pending = True
            continue
        if token.kind == "ident" and token.text == "non":
            if (
                i + 2 < len(tokens)
                and tokens[i + 1].text == "-"
                and tokens[i + 2].text == "sealed"
            ):
                i += 3
                continue
        if token.kind == "ident" and token.text in MODIFIERS:
            i += 1
            continue
        if token.kind == "ident" and token.text == "package" and package is None and brace == 0:
            name, i = _read_dotted(tokens, i + 1)
            package = name or None
            if pending:
                package_deprecated = True
                pending = False
            continue
        if token.kind == "ident" and token.text in TYPE_KEYWORDS:
            j = i + 1
            while j < len(tokens) and tokens[j].kind == "comment":
                j += 1
            if j < len(tokens) and tokens[j].kind == "ident":
                enclosing = tuple(name for name, _depth in type_stack)
                declared.append((tokens[j].text, enclosing))
                if pending:
                    deprecated.append((tokens[j].text, enclosing))
                pending_type = tokens[j].text
                pending = False
                i = j + 1
                continue
            pending = False
            i += 1
            continue
        if token.kind == "ident":
            pending = False
        i += 1
    declared_fqcns = []
    declared_simples = []
    for simple, enclosing in declared:
        declared_simples.append(simple)
        declared_fqcns.append(_qualify(package, enclosing, simple))
    symbols = FileSymbols(
        package=package,
        package_deprecated=package_deprecated,
        declared_simples=frozenset(declared_simples),
        declared_fqcns=frozenset(declared_fqcns),
    )
    return symbols, deprecated


def _read_dotted(tokens: list[Token], i: int) -> tuple[str, int]:
    parts: list[str] = []
    while i < len(tokens) and tokens[i].kind == "ident":
        parts.append(tokens[i].text)
        i += 1
        if i < len(tokens) and tokens[i].text == ".":
            i += 1
            continue
        break
    return ".".join(parts), i


def _qualify(package: str | None, enclosing: tuple[str, ...], simple: str) -> str:
    parts = [*(package.split(".") if package else ()), *enclosing, simple]
    return ".".join(part for part in parts if part)


def project_deprecated_index(repo: str, rev: str) -> DeprecatedIndex:
    index = DeprecatedIndex()
    proc = run_git(repo, "grep", "-l", "-F", "@Deprecated", rev, "--", "*.java", check=False)
    if proc.returncode not in (0, 1):
        fail(proc.stderr.decode("utf-8", "replace").strip() or "git grep failed")
    if proc.returncode == 1:
        return index
    prefix = rev + ":"
    for raw in proc.stdout.splitlines():
        text = raw.decode("utf-8", "replace")
        path = text[len(prefix) :] if text.startswith(prefix) else text.split(":", 1)[-1]
        show = run_git(repo, "show", f"{rev}:{path}")
        source = decode_text(show.stdout)
        if source is None or "@Deprecated" not in source:
            continue
        symbols, deprecated = scan_symbols(tokenize(source))
        if symbols.package_deprecated and symbols.package:
            index.packages.add(symbols.package)
        for simple, enclosing in deprecated:
            fqcn = _qualify(symbols.package, enclosing, simple)
            index.add_type(fqcn, symbols.package or "", simple, not enclosing)
    return index


def parse_imports(tokens: list[Token]) -> tuple[dict[str, str], set[str]]:
    explicit: dict[str, str] = {}
    stars: set[str] = set()
    i = 0
    while i < len(tokens):
        token = tokens[i]
        if not (token.kind == "ident" and token.text == "import"):
            i += 1
            continue
        i += 1
        if i < len(tokens) and tokens[i].text == "static":
            i += 1
        parts: list[str] = []
        star = False
        while i < len(tokens) and tokens[i].text != ";":
            if tokens[i].kind == "ident":
                parts.append(tokens[i].text)
            elif tokens[i].text == "*":
                star = True
            i += 1
        if star and parts:
            stars.add(".".join(parts))
        elif parts:
            explicit[parts[-1]] = ".".join(parts)
        i += 1
    return explicit, stars


def suppression_lines(tokens: list[Token]) -> tuple[bool, list[tuple[int, int]]]:
    """Return file-level suppression and inclusive line ranges of suppressed blocks."""
    file_level = False
    ranges: list[tuple[int, int]] = []
    brace = 0
    paren = 0
    pending = False
    pending_line = 0
    active: list[tuple[int, int]] = []
    i = 0
    while i < len(tokens):
        token = tokens[i]
        if token.kind == "punct" and token.text == "@" and _is_deprecation_suppression(tokens, i):
            pending = True
            pending_line = token.line
            i += 2
            if i < len(tokens) and tokens[i].text == "(":
                i = _skip_parens(tokens, i)
            continue
        if token.text == "{":
            brace += 1
            if pending:
                if brace == 1 and paren == 0:
                    file_level = True
                else:
                    active.append((brace, pending_line))
                pending = False
            i += 1
            continue
        if token.text == "}":
            brace -= 1
            still: list[tuple[int, int]] = []
            for depth, start in active:
                if depth > brace:
                    ranges.append((start, token.line))
                else:
                    still.append((depth, start))
            active = still
            i += 1
            continue
        if token.text == "(":
            paren += 1
        elif token.text == ")":
            paren = max(0, paren - 1)
        elif token.text == ";" and paren == 0 and pending:
            ranges.append((pending_line, token.line))
            pending = False
        i += 1
    return file_level, ranges


def _is_deprecation_suppression(tokens: list[Token], i: int) -> bool:
    if i + 1 >= len(tokens) or tokens[i + 1].text != "SuppressWarnings":
        return False
    if i + 2 >= len(tokens) or tokens[i + 2].text != "(":
        return False
    end = _skip_parens(tokens, i + 2)
    return any(token.kind == "string" and "deprecation" in token.text for token in tokens[i + 2 : end])


def _line_allowed(lines: list[str], line: int, ranges: list[tuple[int, int]]) -> bool:
    if 1 <= line <= len(lines):
        window = lines[line - 1 : line]
        if line >= 2:
            window.append(lines[line - 2])
        if any("review-lint: allow-deprecated" in text for text in window):
            return True
    return any(start <= line <= end for start, end in ranges)


def _match_deprecated(
    parts: list[str],
    index: DeprecatedIndex,
    scope: Scope,
) -> DeprecatedType | str | None:
    best: DeprecatedType | None = None
    best_len = 0
    for start in range(len(parts)):
        for end in range(len(parts), start, -1):
            name = ".".join(parts[start:end])
            typ = index.types_by_fqcn.get(name)
            if typ and (end - start) > best_len:
                best = typ
                best_len = end - start
            if best_len == len(parts):
                break
        if best_len == len(parts):
            break
    if best and best.fqcn not in scope.symbols.declared_fqcns:
        return best
    if len(parts) >= 2 and parts[0][:1].isupper():
        nested = _resolve_nested(parts, index, scope)
        if nested:
            return nested
    if len(parts) == 1:
        return _resolve_simple(parts[0], index, scope)
    if parts and parts[0][:1].isupper():
        resolved = _resolve_simple(parts[0], index, scope)
        if resolved:
            return resolved
    for split in range(1, len(parts)):
        package = ".".join(parts[:split])
        if (
            package in index.packages
            and parts[split][:1].isupper()
            and not _own_package(package, scope)
        ):
            return package
    joined = ".".join(parts)
    if joined in index.packages and not _own_package(joined, scope):
        return joined
    return None


def _lookup_deprecated(fqcn: str, index: DeprecatedIndex, scope: Scope) -> DeprecatedType | None:
    typ = index.types_by_fqcn.get(fqcn)
    if typ and typ.fqcn not in scope.symbols.declared_fqcns:
        return typ
    return None


def _resolve_nested(
    parts: list[str],
    index: DeprecatedIndex,
    scope: Scope,
) -> DeprecatedType | None:
    """Resolve Outer.Inner when only the nested type is deprecated.

    A type declared in this file, or a single-type import, hides java.lang,
    the rest of the package, and star imports. Searching past that binding
    reports a different deprecated type than the one in scope.
    """
    head = parts[0]
    rest = ".".join(parts[1:])
    declared_here = head in scope.symbols.declared_simples and head not in scope.explicit
    if declared_here:
        package = scope.symbols.package
        fqcn = f"{package}.{'.'.join(parts)}" if package else ".".join(parts)
        return _lookup_deprecated(fqcn, index, scope)
    if head in scope.explicit:
        return _lookup_deprecated(f"{scope.explicit[head]}.{rest}", index, scope)
    candidates = []
    file_package = scope.symbols.package
    if file_package and not scope.symbols.package_deprecated:
        candidates.append(f"{file_package}.{'.'.join(parts)}")
    candidates.append(f"java.lang.{'.'.join(parts)}")
    for package in scope.stars:
        if _own_package(package, scope):
            continue
        candidates.append(f"{package}.{'.'.join(parts)}")
    for fqcn in candidates:
        typ = _lookup_deprecated(fqcn, index, scope)
        if typ:
            return typ
    return None


def _own_package(package: str, scope: Scope) -> bool:
    return scope.symbols.package_deprecated and package == scope.symbols.package


def _resolve_simple(name: str, index: DeprecatedIndex, scope: Scope) -> DeprecatedType | str | None:
    if not name[:1].isupper():
        return None
    if name in scope.symbols.declared_simples and name not in scope.explicit:
        return None
    if name in scope.explicit:
        fqcn = scope.explicit[name]
        typ = index.types_by_fqcn.get(fqcn)
        if typ and typ.fqcn not in scope.symbols.declared_fqcns:
            return typ
        package = fqcn.rsplit(".", 1)[0] if "." in fqcn else ""
        if package in index.packages and not _own_package(package, scope) and fqcn not in scope.symbols.declared_fqcns:
            return package
        return None
    java_lang = f"java.lang.{name}"
    typ = index.types_by_fqcn.get(java_lang)
    if typ and java_lang not in scope.symbols.declared_fqcns:
        return typ
    file_package = scope.symbols.package
    if file_package and not scope.symbols.package_deprecated:
        fqcn = f"{file_package}.{name}"
        typ = index.types_by_fqcn.get(fqcn)
        if typ and typ.top_level and fqcn not in scope.symbols.declared_fqcns:
            return typ
    for package in scope.stars:
        if _own_package(package, scope):
            continue
        fqcn = f"{package}.{name}"
        typ = index.types_by_fqcn.get(fqcn)
        if typ and fqcn not in scope.symbols.declared_fqcns:
            return typ
        if package in index.packages:
            return package
    return None


def deprecated_uses(
    path: str,
    source: str,
    added: set[int],
    index: DeprecatedIndex,
) -> list[Finding]:
    tokens = [token for token in tokenize(source) if token.kind != "comment"]
    symbols, _deprecated = scan_symbols(tokens)
    explicit, stars = parse_imports(tokens)
    scope = Scope(symbols, explicit, frozenset(stars))
    file_level, ranges = suppression_lines(tokens)
    if file_level:
        return []
    lines = source.splitlines()
    findings: list[Finding] = []
    seen: set[tuple[int, str]] = set()
    chain: list[Token] = []

    def flush() -> None:
        if not chain:
            return
        parts = [token.text for token in chain if token.kind == "ident"]
        use_lines = [token.line for token in chain if token.line in added]
        chain.clear()
        if not parts or not use_lines:
            return
        if len(parts) == 1:
            previous = _previous_significant(tokens, chain_start[0])
            if previous and previous.text in TYPE_KEYWORDS | {"package"}:
                return
        match = _match_deprecated(parts, index, scope)
        if match is None:
            return
        line = use_lines[-1]
        if _line_allowed(lines, line, ranges):
            return
        label = match if isinstance(match, str) else match.fqcn
        key = (line, label)
        if key in seen:
            return
        seen.add(key)
        if isinstance(match, str):
            message = f"New code uses deprecated package {match}."
        else:
            message = f"New code uses deprecated class {match.fqcn}."
        findings.append(Finding("Deprecated class", path, message, line))

    chain_start = [0]
    expect_ident = False
    for token_index, token in enumerate(tokens):
        if token.kind == "ident":
            if not expect_ident:
                flush()
                chain_start[0] = token_index
            chain.append(token)
            expect_ident = False
            continue
        if token.kind == "punct" and token.text == "." and chain:
            expect_ident = True
            continue
        flush()
        expect_ident = False
    flush()
    return findings


def _previous_significant(tokens: list[Token], index: int) -> Token | None:
    j = index - 1
    while j >= 0 and tokens[j].kind == "comment":
        j -= 1
    return tokens[j] if j >= 0 else None


def parse_raw_diff(repo: str, base: str, head: str) -> list[Change]:
    proc = run_git(repo, "diff", "-M", "--raw", "--abbrev=40", "-z", f"{base}...{head}", check=False)
    if proc.returncode != 0:
        detail = proc.stderr.decode("utf-8", "replace").strip()
        fail(detail or f"git diff {base}...{head} failed")
    parts = proc.stdout.split(b"\0")
    changes: list[Change] = []
    i = 0
    while i < len(parts):
        header = parts[i]
        if not header:
            break
        i += 1
        if i >= len(parts):
            break
        meta = header.decode("utf-8", "replace")
        fields = meta[1:].split(" ") if meta.startswith(":") else meta.split(" ")
        if len(fields) < 5:
            fail(f"Unexpected git diff header: {meta}")
        old_mode, new_mode, old_sha, new_sha, status = fields[:5]
        first = parts[i].decode("utf-8", "replace")
        i += 1
        old_path = first
        new_path = first
        if status[:1] in ("R", "C"):
            if i >= len(parts):
                fail(f"Rename diff is missing the destination path: {meta}")
            new_path = parts[i].decode("utf-8", "replace")
            i += 1
        changes.append(
            Change(
                status=status,
                old_mode=old_mode,
                new_mode=new_mode,
                old_sha=old_sha,
                new_sha=new_sha,
                old_path=old_path,
                new_path=new_path,
            )
        )
    return changes


def _zero_sha(sha: str) -> bool:
    return bool(sha) and set(sha) <= {"0"}


def _blob(repo: str, sha: str) -> bytes | None:
    if _zero_sha(sha):
        return None
    proc = run_git(repo, "cat-file", "blob", sha)
    return proc.stdout


def _regular_file(mode: str) -> bool:
    return mode in ("100644", "100755")


def _make_executable(path: Path) -> None:
    path.chmod(path.stat().st_mode | 0o111)


def pmd_binary() -> Path | None:
    path = PMD_HOME / "bin" / "pmd"
    if not path.is_file():
        return None
    # zipfile.extract does not keep the Unix executable bit, so the launcher
    # arrives as a normal file. The shell script must be executable to run.
    if not os.access(path, os.X_OK):
        _make_executable(path)
    if os.access(path, os.X_OK):
        return path
    return None


def ensure_pmd() -> Path:
    binary = pmd_binary()
    if binary:
        return binary
    PMD_HOME.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="pmd-dist-") as tmp:
        archive = Path(tmp) / "pmd.zip"
        _download(PMD_URL, archive)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        if digest != PMD_SHA256:
            fail(f"PMD archive sha256 is {digest}, expected {PMD_SHA256}.")
        with zipfile.ZipFile(archive) as zf:
            for info in zf.infolist():
                if info.filename.startswith("/") or ".." in Path(info.filename).parts:
                    fail(f"Unsafe path in the PMD archive: {info.filename}")
            zf.extractall(PMD_HOME.parent)
    binary = pmd_binary()
    if not binary:
        expected = PMD_HOME / "bin" / "pmd"
        if expected.is_file():
            fail(f"PMD launcher is not executable: {expected}.")
        fail(f"PMD binary not found after extract at {expected}.")
    return binary


def _download(url: str, dest: Path) -> None:
    import urllib.request

    try:
        urllib.request.urlretrieve(url, dest)
    except OSError as exc:
        fail(f"Could not download {url}: {exc}")


def run_pmd(files: dict[str, Path]) -> list[Finding]:
    """Run PMD on extracted head blobs.

    ``files`` maps a repository path to the extracted file.
    """
    if not files:
        return []
    if not RULESET.is_file():
        fail(f"PMD ruleset not found at {RULESET}.")
    binary = ensure_pmd()
    with tempfile.TemporaryDirectory(prefix="pmd-check-") as tmp:
        root = Path(tmp)
        listing = root / "files.txt"
        report = root / "report.xml"
        roots: dict[str, str] = {}
        lines = []
        for repo_path, source in files.items():
            lines.append(str(source))
            roots[os.path.normpath(str(source))] = repo_path
        listing.write_text("\n".join(lines) + "\n", encoding="utf-8")
        proc = subprocess.run(
            [
                str(binary),
                "check",
                "--no-cache",
                "--no-progress",
                "--no-fail-on-violation",
                "--no-fail-on-error",
                "--use-version",
                "java-21",
                "-f",
                "xml",
                "-r",
                str(report),
                "-R",
                str(RULESET),
                "--file-list",
                str(listing),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if not report.is_file():
            detail = (proc.stderr or proc.stdout or "").strip()
            fail(detail or f"PMD exited {proc.returncode} without a report.")
        findings = []
        tree = ElementTree.parse(report)
        for file_node in tree.getroot():
            tag = file_node.tag.rsplit("}", 1)[-1]
            if tag == "file":
                repo_path = roots.get(os.path.normpath(file_node.get("name") or ""), "")
                for child in file_node:
                    child_name = child.tag.rsplit("}", 1)[-1]
                    if child_name != "violation" or not repo_path:
                        continue
                    line_text = child.get("beginline")
                    line = int(line_text) if line_text and line_text.isdigit() else None
                    rule = child.get("rule") or "PMD"
                    message = " ".join((child.text or "").split())
                    findings.append(
                        Finding("Optimization", repo_path, f"PMD {rule}: {message}", line)
                    )
            elif tag in ("error", "processingError"):
                repo_path = roots.get(os.path.normpath(file_node.get("filename") or file_node.get("file") or ""), "")
                message = file_node.get("msg") or file_node.get("message") or "PMD could not parse this file."
                if repo_path:
                    findings.append(Finding("Optimization", repo_path, f"PMD error: {message}"))
        return findings


def _filter_pmd(findings: Iterable[Finding], added_by_path: dict[str, set[int]]) -> list[Finding]:
    kept = []
    for finding in findings:
        if finding.message.startswith("PMD error"):
            kept.append(finding)
            continue
        added = added_by_path.get(finding.path, set())
        if finding.line in added:
            kept.append(finding)
    return kept


def evaluate(repo: str, base: str, head: str, *, skip_pmd: bool = False) -> list[Finding]:
    for rev, label in ((base, "base"), (head, "head")):
        probe = run_git(repo, "cat-file", "-e", f"{rev}^{{commit}}", check=False)
        if probe.returncode != 0:
            fail(f"The {label} commit {rev} is not in {repo}.")
    changes = parse_raw_diff(repo, base, head)
    findings: list[Finding] = []
    java_blobs: dict[str, bytes] = {}
    added_by_path: dict[str, set[int]] = {}
    main_java = False
    for change in changes:
        if change.status[:1] == "D":
            continue
        if not _regular_file(change.new_mode):
            continue
        new_blob = _blob(repo, change.new_sha)
        old_blob = _blob(repo, change.old_sha) if change.status[:1] != "A" else None
        if new_blob is None:
            continue
        path = change.new_path
        findings.extend(line_ending_findings(path, old_blob, new_blob))
        findings.extend(reformat_findings(path, old_blob, new_blob))
        if not is_main_java(path) or looks_binary(new_blob):
            continue
        text = decode_text(normalized_newlines(new_blob))
        if text is None:
            findings.append(Finding("Deprecated class", path, "Java file is not valid UTF-8."))
            continue
        old_text = None
        if old_blob is not None and not looks_binary(old_blob):
            old_norm = normalized_newlines(old_blob)
            old_text = decode_text(old_norm)
        main_java = True
        added_by_path[path] = added_line_numbers(old_text, text)
        java_blobs[path] = new_blob
    if main_java:
        # Copy the cached JDK index. Adding repository types must not change it.
        jdk_index = jdk_deprecated_index(java_home())
        index = DeprecatedIndex(
            types_by_fqcn=dict(jdk_index.types_by_fqcn),
            packages=set(jdk_index.packages),
        )
        project = project_deprecated_index(repo, head)
        for typ in project.types_by_fqcn.values():
            index.add_type(typ.fqcn, typ.package, typ.simple, typ.top_level)
        index.packages.update(project.packages)
        for path, blob in java_blobs.items():
            text = decode_text(normalized_newlines(blob))
            if text is None:
                continue
            findings.extend(deprecated_uses(path, text, added_by_path.get(path, set()), index))
        if not skip_pmd:
            with tempfile.TemporaryDirectory(prefix="review-src-") as tmp:
                extracted: dict[str, Path] = {}
                for path, blob in java_blobs.items():
                    dest = Path(tmp) / path
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    dest.write_bytes(blob)
                    extracted[path] = dest
                pmd_findings = run_pmd(extracted)
            findings.extend(_filter_pmd(pmd_findings, added_by_path))
    return findings


def closing_issue_numbers(body: str, repo: str) -> list[int]:
    """Issue numbers this repository would close from a pull request body."""
    text = re.sub(r"<!--.*?-->", "", body or "", flags=re.DOTALL)
    owner, name = repo.split("/", 1) if "/" in repo else ("", repo)
    numbers: list[int] = []
    seen: set[int] = set()
    for match in _CLOSING_REF.finditer(text):
        link_owner = match.group("url_owner") or match.group("qual_owner")
        link_repo = match.group("url_repo") or match.group("qual_repo")
        if link_owner and (link_owner != owner or link_repo != name):
            continue
        number = int(match.group("num") or match.group("url_num") or match.group("qual_num"))
        if number in seen:
            continue
        seen.add(number)
        numbers.append(number)
    return numbers


def milestone_findings(numbers: list[int], issues: dict[int, LinkedIssue | None]) -> IssueCheck:
    """Fail only when the pull request does not close an issue.

    An issue that has a milestone sets ``planned work`` and does not fail the check.
    """
    if not numbers:
        return IssueCheck(
            findings=[
                Finding(
                    "Issue",
                    "",
                    "The pull request does not close an issue. Add `Closes #N`.",
                )
            ],
            planned_work=False,
            notes=[],
        )
    notes: list[str] = []
    planned = False
    for number in numbers:
        issue = issues.get(number)
        ref = f"#{number}"
        if issue is None:
            notes.append(f"{ref} could not be read.")
            continue
        if issue.is_pr:
            notes.append(f"{ref} is a pull request, so it does not set `planned work`.")
            continue
        if not issue.milestone_title:
            notes.append(f"{ref} has no milestone.")
            continue
        planned = True
        state = "open" if issue.milestone_open else "closed"
        notes.append(f"{ref} is in the {state} milestone {issue.milestone_title}. `planned work` is set.")
    return IssueCheck(findings=[], planned_work=planned, notes=notes)


def _fetch_pr_body(repo_slug: str, pr_number: int) -> str:
    proc = subprocess.run(
        ["gh", "api", f"repos/{repo_slug}/pulls/{pr_number}", "--jq", ".body // \"\""],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout or "").strip()
        raise RuntimeError(detail or f"Could not read pull request #{pr_number}.")
    return proc.stdout


def _fetch_linked_issue(repo_slug: str, number: int) -> LinkedIssue | None:
    proc = subprocess.run(
        ["gh", "api", f"repos/{repo_slug}/issues/{number}"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        return None
    data = json.loads(proc.stdout)
    milestone = data.get("milestone") or {}
    return LinkedIssue(
        number=number,
        is_pr="pull_request" in data,
        milestone_title=milestone.get("title"),
        milestone_open=milestone.get("state") == "open",
    )


def issue_milestone_findings(repo_slug: str, pr_number: int) -> IssueCheck:
    try:
        body = _fetch_pr_body(repo_slug, pr_number)
    except (RuntimeError, OSError) as exc:
        return IssueCheck(
            findings=[Finding("Issue", "", f"The pull request body could not be read. {exc}")],
            planned_work=False,
            notes=[],
        )
    numbers = closing_issue_numbers(body, repo_slug)
    issues = {number: _fetch_linked_issue(repo_slug, number) for number in numbers}
    return milestone_findings(numbers, issues)


def format_report(
    findings: list[Finding],
    *,
    main_java: bool,
    issue_notes: list[str] | None = None,
) -> str:
    lines = ["## Review readiness", ""]
    if findings:
        lines.append(f"Result: **not ready** ({len(findings)} finding{'s' if len(findings) != 1 else ''}).")
    else:
        lines.append("Result: **ready for review**.")
    lines.append("")
    if not main_java:
        lines.append("No production Java (`src/main`) changed, so the deprecated-class and PMD checks did not run.")
        lines.append("")
    if issue_notes:
        lines.append("### Issue")
        lines.append("")
        for note in issue_notes:
            lines.append(f"- {note}")
        lines.append("")
    order = ["Issue", "Line endings", "Reformat", "Deprecated class", "Optimization"]
    grouped: dict[str, list[Finding]] = {name: [] for name in order}
    for finding in findings:
        grouped.setdefault(finding.check, []).append(finding)
    for name in order:
        items = grouped.get(name) or []
        if not items:
            continue
        lines.append(f"### {name}")
        lines.append("")
        for item in items[:100]:
            if not item.path:
                lines.append(f"- {item.message}")
                continue
            where = f"`{item.path}`"
            if item.line:
                where += f":{item.line}"
            lines.append(f"- {where}: {item.message}")
        if len(items) > 100:
            lines.append(f"- … and {len(items) - 100} more.")
        lines.append("")
    if any(item.check == "Deprecated class" for item in findings):
        lines.append(
            "To keep a deprecated class on purpose, put `@SuppressWarnings(\"deprecation\")` "
            "on that method or class, or add `review-lint: allow-deprecated` on the line."
        )
        lines.append("")
    if any(item.check == "Optimization" for item in findings):
        lines.append(
            "A PMD finding on an added line can be suppressed with `// NOPMD` "
            "or `@SuppressWarnings(\"PMD.RuleName\")`."
        )
        lines.append("")
    if not findings:
        lines.append(
            "Line endings are unchanged, the diff is not a reformat, and new production Java passed the lint rules."
        )
        lines.append("")
    return "\n".join(lines).rstrip() + "\n"


def emit_annotations(findings: list[Finding]) -> None:
    for finding in findings[:50]:
        message = finding.message.replace("\n", " ").replace("\r", " ")
        location = f"file={finding.path}"
        if finding.line:
            location += f",line={finding.line}"
        print(f"::error {location}::{finding.check}: {message}")


def write_summary(report: str, report_file: str | None = None) -> None:
    print(report, end="" if report.endswith("\n") else "\n")
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write(report)
    if report_file:
        Path(report_file).write_text(report, encoding="utf-8")


def check(
    repo: str,
    base: str,
    head: str,
    *,
    skip_pmd: bool = False,
    pr_number: int | None = None,
    repo_slug: str | None = None,
    report_file: str | None = None,
    planned_work_file: str | None = None,
) -> int:
    changes = parse_raw_diff(repo, base, head)
    main_java = any(
        change.status[:1] != "D" and _regular_file(change.new_mode) and is_main_java(change.new_path)
        for change in changes
    )
    findings = evaluate(repo, base, head, skip_pmd=skip_pmd)
    issue_notes: list[str] = []
    planned_work = False
    if pr_number is not None and repo_slug:
        issue_check = issue_milestone_findings(repo_slug, pr_number)
        findings.extend(issue_check.findings)
        issue_notes = issue_check.notes
        planned_work = issue_check.planned_work
    if planned_work_file:
        Path(planned_work_file).write_text("true\n" if planned_work else "false\n", encoding="utf-8")
    write_summary(
        format_report(findings, main_java=main_java, issue_notes=issue_notes),
        report_file,
    )
    emit_annotations(findings)
    return 1 if findings else 0


def self_test() -> None:
    _test_make_executable()
    _test_issue_links()
    _test_symbols()
    _test_class_parser()
    _test_deprecated_resolution()
    _test_git_diffs()
    if pmd_binary() or os.environ.get("REVIEW_READINESS_INSTALL_PMD") == "1":
        _test_pmd_smoke()
    print("review_readiness self-test passed")


def _test_issue_links() -> None:
    repo = "ClickHouse/clickhouse-java"
    body = """
    ## Summary
    Closes <!-- Link to an issue to close on merge. -->
    Fixes #3504
    Also closes ClickHouse/clickhouse-java#3417 and fixes #3504.
    See https://github.com/ClickHouse/clickhouse-java/issues/3468.
    Closes https://github.com/ClickHouse/clickhouse-java/issues/3468
    Closes other/repo#9
    <!-- Closes #1 -->
    """
    assert closing_issue_numbers(body, repo) == [3504, 3417, 3468]
    assert closing_issue_numbers("No link here.", repo) == []

    open_issue = LinkedIssue(3504, False, "0.12.0", True)
    planned = milestone_findings([3504], {3504: open_issue})
    assert planned.findings == [] and planned.planned_work
    missing = milestone_findings([], {})
    assert len(missing.findings) == 1 and "does not close an issue" in missing.findings[0].message
    assert not missing.planned_work
    bare = milestone_findings([10], {10: LinkedIssue(10, False, None, False)})
    assert bare.findings == [] and not bare.planned_work and "no milestone" in bare.notes[0]
    closed = milestone_findings([11], {11: LinkedIssue(11, False, "0.9.0", False)})
    assert closed.findings == [] and closed.planned_work and "closed milestone" in closed.notes[0]
    as_pr = milestone_findings([12], {12: LinkedIssue(12, True, "0.12.0", True)})
    assert as_pr.findings == [] and not as_pr.planned_work
    unread = milestone_findings([13], {13: None})
    assert unread.findings == [] and "could not be read" in unread.notes[0]


def _test_make_executable() -> None:
    home = Path(tempfile.mkdtemp(prefix="review-exec-"))
    try:
        script = home / "pmd"
        script.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        script.chmod(0o644)
        assert script.is_file()
        assert not os.access(script, os.X_OK)
        _make_executable(script)
        assert os.access(script, os.X_OK)
    finally:
        shutil.rmtree(home)


def _test_symbols() -> None:
    symbols, deprecated = scan_symbols(
        tokenize(
            """
            package demo;
            /** @deprecated not the annotation */
            public class Kept {
                @Deprecated
                public void old() {}
            }
            """
        )
    )
    assert symbols.package == "demo"
    assert not symbols.package_deprecated
    assert deprecated == []
    assert "Kept" in symbols.declared_simples

    _symbols, deprecated = scan_symbols(
        tokenize(
            """
            package demo;
            @Deprecated
            public class Old {
                @Deprecated
                static class Inner {}
            }
            """
        )
    )
    assert ("Old", ()) in deprecated
    assert ("Inner", ("Old",)) in deprecated

    symbols, deprecated = scan_symbols(
        tokenize(
            """
            @Deprecated
            package demo.legacy;
            """
        )
    )
    assert symbols.package == "demo.legacy"
    assert symbols.package_deprecated
    assert deprecated == []

    _symbols, deprecated = scan_symbols(
        tokenize(
            """
            public enum Kind {
                @Deprecated
                OLD(1),
                NEW(2);
                Kind(int v) {}
            }
            """
        )
    )
    assert deprecated == []

    source = """
        package app;
        public class App {
            @SuppressWarnings("deprecation")
            void allowed() {
                Old value = new Old();
            }
            void denied() {
                Old value = new Old();
            }
        }
        """
    tokens = tokenize(source)
    file_level, ranges = suppression_lines(tokens)
    assert not file_level
    assert any(start <= 5 <= end for start, end in ranges)
    denied_line = next(token.line for token in tokens if token.text == "denied")
    assert not any(start <= denied_line <= end for start, end in ranges)

    file_level, _ranges = suppression_lines(
        tokenize(
            """
            @SuppressWarnings("deprecation")
            public class App {
                void denied() { Old value = new Old(); }
            }
            """
        )
    )
    assert file_level

    _symbols, deprecated = scan_symbols(
        tokenize(
            """
            package demo;
            @Deprecated
            @com.example.Marker
            public class Old {
                public void live() {}
            }
            """
        )
    )
    assert ("Old", ()) in deprecated

    _symbols, deprecated = scan_symbols(
        tokenize(
            """
            package demo;
            public class Kept {
                @Deprecated
                @com.example.Marker
                public void old() {}
            }
            """
        )
    )
    assert deprecated == []

    index = DeprecatedIndex()
    index.add_type("demo.Old.Inner", "demo", "Inner", False)
    app = FileSymbols("app", False, frozenset(), frozenset())
    imported = _match_deprecated(["Old", "Inner"], index, Scope(app, {"Old": "demo.Old"}, frozenset()))
    assert isinstance(imported, DeprecatedType) and imported.fqcn == "demo.Old.Inner"
    same_package = FileSymbols("demo", False, frozenset(), frozenset())
    local = _match_deprecated(["Old", "Inner"], index, Scope(same_package, {}, frozenset()))
    assert isinstance(local, DeprecatedType) and local.fqcn == "demo.Old.Inner"
    starred = _match_deprecated(["Old", "Inner"], index, Scope(app, {}, frozenset({"demo"})))
    assert isinstance(starred, DeprecatedType) and starred.fqcn == "demo.Old.Inner"
    index.add_type("com.legacy.Outer.Inner", "com.legacy", "Inner", False)
    hidden_import = _match_deprecated(
        ["Outer", "Inner"],
        index,
        Scope(app, {"Outer": "com.safe.Outer"}, frozenset({"com.legacy"})),
    )
    assert hidden_import is None
    declared = FileSymbols("app", False, frozenset({"Outer"}), frozenset({"app.Outer"}))
    hidden_local = _match_deprecated(
        ["Outer", "Inner"],
        index,
        Scope(declared, {}, frozenset({"com.legacy"})),
    )
    assert hidden_local is None


def _test_class_parser() -> None:
    index = jdk_deprecated_index(java_home())
    assert "java.util.Observable" in index.types_by_fqcn, "java.util.Observable"
    # Compiler was removed from the JDK after 17. SecurityManager stays deprecated.
    assert "java.lang.SecurityManager" in index.types_by_fqcn, "java.lang.SecurityManager"
    assert "java.lang.String" not in index.types_by_fqcn, "java.lang.String"
    assert "java.util.Date" not in index.types_by_fqcn, "java.util.Date"
    observable = index.types_by_fqcn["java.util.Observable"]
    assert observable.simple == "Observable"
    assert observable.package == "java.util"
    assert observable.top_level


def _test_deprecated_resolution() -> None:
    home = Path(tempfile.mkdtemp(prefix="review-depr-"))
    try:
        repo = str(home)
        _git_init(repo)
        _write_tree(
            repo,
            {
                "src/main/java/demo/Old.java": _j(
                    """
                    package demo;
                    @Deprecated
                    public class Old {
                        public void keep() {}
                    }
                    """
                ),
                "src/main/java/demo/legacy/package-info.java": _j(
                    """
                    @Deprecated
                    package demo.legacy;
                    """
                ),
                "src/main/java/demo/legacy/Inside.java": _j(
                    """
                    package demo.legacy;
                    public class Inside {
                        public void keep() {}
                    }
                    """
                ),
                "src/main/java/app/App.java": _j(
                    """
                    package app;
                    public class App {
                        void unused() {}
                    }
                    """
                ),
            },
        )
        base = _commit(repo, "base")
        _write_tree(
            repo,
            {
                "src/main/java/demo/Old.java": _j(
                    """
                    package demo;
                    @Deprecated
                    public class Old {
                        public void keep() {}
                        void extra() { Old self = this; }
                    }
                    """
                ),
                "src/main/java/demo/legacy/package-info.java": _j(
                    """
                    @Deprecated
                    package demo.legacy;
                    """
                ),
                "src/main/java/demo/legacy/Inside.java": _j(
                    """
                    package demo.legacy;
                    public class Inside {
                        public void keep() {}
                        void more() { Inside self = this; }
                    }
                    """
                ),
                "src/main/java/app/App.java": _j(
                    """
                    package app;
                    import demo.Old;
                    import demo.legacy.Inside;
                    import java.util.Observable;
                    public class App {
                        void unused() {
                            Old old = new Old();
                            Inside inside = new Inside();
                            Observable observers = new Observable();
                        }
                    }
                    """
                ),
                "src/main/java/app/Allowed.java": _j(
                    """
                    package app;
                    public class Allowed {
                        @SuppressWarnings("deprecation")
                        void fine() { demo.Old old = new demo.Old(); }
                    }
                    """
                ),
            },
        )
        head = _commit(repo, "head")
        findings = [
            item
            for item in evaluate(repo, base, head, skip_pmd=True)
            if item.check == "Deprecated class"
        ]
        by_path = {item.path: item.message for item in findings}
        assert "src/main/java/demo/Old.java" not in by_path
        assert "src/main/java/demo/legacy/Inside.java" not in by_path
        assert "src/main/java/app/Allowed.java" not in by_path
        app = [item.message for item in findings if item.path == "src/main/java/app/App.java"]
        assert any("demo.Old" in message for message in app)
        assert any("demo.legacy" in message for message in app)
        assert any("java.util.Observable" in message for message in app)
    finally:
        shutil.rmtree(home)


def _test_git_diffs() -> None:
    home = Path(tempfile.mkdtemp(prefix="review-diff-"))
    try:
        repo = str(home)
        _git_init(repo)
        original = _j(
            """
            package sample;
            public class Sample {
                int value() {
                    return 1;
                }
            }
            """
        )
        _write_tree(repo, {"src/Sample.java": original, "notes.md": b"Hello\nworld\n"})
        base = _commit(repo, "base")

        changed = _j(
            """
            package sample;
            public class Sample {
                int value() {
                    return 2;
                }
            }
            """
        )
        _write_tree(repo, {"src/Sample.java": changed, "notes.md": b"Hello world\n"})
        head = _commit(repo, "real edit")
        assert evaluate(repo, base, head, skip_pmd=True) == []

        crlf = changed.replace(b"\n", b"\r\n")
        _write_tree(repo, {"src/Sample.java": crlf, "notes.md": b"Hello world\n"})
        eol = _commit(repo, "crlf")
        endings = evaluate(repo, head, eol, skip_pmd=True)
        assert len(endings) == 1 and endings[0].check == "Line endings"

        indented = _j(
            """
            package sample;
            public class Sample {
                    int value() {
                        return 2;
                    }
            }
            """
        )
        _write_tree(repo, {"src/Sample.java": indented, "notes.md": b"Hello world\n"})
        formatted = _commit(repo, "indent")
        reformats = evaluate(repo, eol, formatted, skip_pmd=True)
        assert any(item.check == "Reformat" for item in reformats)

        _write_tree(
            repo,
            {
                "src/Sample.java": indented,
                "notes.md": b"Hello world\n",
                "src/New.java": b"class New {\r\n}\r\n",
            },
        )
        added = _commit(repo, "new crlf")
        new_file = evaluate(repo, formatted, added, skip_pmd=True)
        assert any(item.path == "src/New.java" and item.check == "Line endings" for item in new_file)

        noisy_before = "package sample;\npublic class Wide {\n" + "".join(
            f"    int field{i} = {i};\n" for i in range(40)
        ) + "}\n"
        noisy_after = "package sample;\npublic class Wide {\n" + "".join(
            f"        int field{i} = {i};\n" for i in range(39)
        ) + "        int field39 = 40;\n}\n"
        _write_tree(repo, {"src/Wide.java": noisy_before.encode(), "notes.md": b"ok\n"})
        wide_base = _commit(repo, "wide base")
        _write_tree(repo, {"src/Wide.java": noisy_after.encode(), "notes.md": b"ok\n"})
        wide_head = _commit(repo, "wide head")
        noisy = evaluate(repo, wide_base, wide_head, skip_pmd=True)
        assert any(item.check == "Reformat" and "mostly formatting" in item.message for item in noisy)

        _write_tree(
            repo,
            {
                "pom.xml": b"<project>\n  <module>a</module>\n</project>\n",
            },
        )
        xml_base = _commit(repo, "xml base")
        _write_tree(
            repo,
            {
                "pom.xml": b"<project>\n    <module>a</module>\n</project>\n",
            },
        )
        xml_head = _commit(repo, "xml head")
        xml = evaluate(repo, xml_base, xml_head, skip_pmd=True)
        assert any(item.check == "Reformat" and item.path == "pom.xml" for item in xml)

        same = b"class OldName {\n    int value() { return 1; }\n}\n"
        _write_tree(repo, {"src/OldName.java": same})
        rename_base = _commit(repo, "rename base")
        _write_tree(repo, {"src/NewName.java": same})
        rename_head = _commit(repo, "rename head")
        renamed_changes = parse_raw_diff(repo, rename_base, rename_head)
        assert any(change.status.startswith("R") for change in renamed_changes), renamed_changes
        assert evaluate(repo, rename_base, rename_head, skip_pmd=True) == []
        _write_tree(repo, {"src/NewName.java": same.replace(b"\n", b"\r\n")})
        crlf_rename = _commit(repo, "rename crlf")
        renamed_eol = evaluate(repo, rename_head, crlf_rename, skip_pmd=True)
        assert any(item.check == "Line endings" for item in renamed_eol), renamed_eol

        imports_a = _j(
            """
            import a.B;
            import a.A;
            class C {}
            """
        )
        imports_b = _j(
            """
            import a.A;
            import a.B;
            class C {}
            """
        )
        _write_tree(repo, {"src/C.java": imports_a})
        import_base = _commit(repo, "imports")
        _write_tree(repo, {"src/C.java": imports_b})
        import_head = _commit(repo, "reordered")
        reordered = evaluate(repo, import_base, import_head, skip_pmd=True)
        assert any("reorders imports" in item.message for item in reordered)
    finally:
        shutil.rmtree(home)


def _test_pmd_smoke() -> None:
    source = Path(tempfile.mkdtemp(prefix="pmd-smoke-"))
    try:
        path = source / "Sample.java"
        path.write_text(
            "\n".join(
                [
                    "package sample;",
                    "import java.util.ArrayList;",
                    "import java.util.List;",
                    "public class Sample {",
                    "    void old() {",
                    "        String value = \"\";",
                    "        for (int i = 0; i < 3; i++) {",
                    "            value += i;",
                    "        }",
                    "    }",
                    "    void fresh() {",
                    "        Integer boxed = new Integer(1);",
                    "        String copy = new String(\"x\");",
                    "        List<String> values = new ArrayList<String>();",
                    "        if (values.size() == 0) {",
                    "            values.add(copy);",
                    "        }",
                    "        boxed = Integer.valueOf(boxed);",
                    "    }",
                    "}",
                    "",
                ]
            ),
            encoding="utf-8",
        )
        findings = run_pmd({"src/main/java/sample/Sample.java": path})
        added = set(range(12, 21))
        fresh = _filter_pmd(findings, {"src/main/java/sample/Sample.java": added})
        rules = {item.message.split(":", 1)[0] for item in fresh}
        assert any("PrimitiveWrapperInstantiation" in item.message for item in fresh), fresh
        assert any("StringInstantiation" in item.message for item in fresh), fresh
        assert not any(item.line is not None and item.line < 12 for item in fresh)
        assert "PMD UseStringBufferForStringAppends" not in rules or all(
            item.line is None or item.line >= 12 for item in fresh
        )
    finally:
        shutil.rmtree(source)


def _j(text: str) -> bytes:
    lines = text.strip("\n").splitlines()
    indent = min((len(line) - len(line.lstrip(" ")) for line in lines if line.strip()), default=0)
    body = "\n".join(line[indent:] if line.strip() else "" for line in lines)
    return (body + "\n").encode()


def _git_init(repo: str) -> None:
    subprocess.run(["git", "init", "-q", "-b", "main", repo], check=True, capture_output=True)


def _write_tree(repo: str, files: dict[str, bytes]) -> None:
    root = Path(repo)
    for child in root.iterdir():
        if child.name == ".git":
            continue
        if child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()
    for rel, data in files.items():
        dest = root / rel
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)


def _commit(repo: str, message: str) -> str:
    run_git(repo, "add", "-A")
    run_git(
        repo,
        "-c",
        "user.email=test@example.com",
        "-c",
        "user.name=test",
        "commit",
        "-q",
        "-m",
        message,
    )
    return run_git(repo, "rev-parse", "HEAD").stdout.decode().strip()


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Check whether a pull request diff is ready for review.")
    parser.add_argument("--self-test", action="store_true", help="Run the built-in checks and exit.")
    parser.add_argument("--base", help="Base commit of the pull request.")
    parser.add_argument("--head", help="Head commit of the pull request.")
    parser.add_argument("--repo", default=".", help="Git working tree. Defaults to the current directory.")
    parser.add_argument("--pr", type=int, help="Pull request number. Enables the milestone check.")
    parser.add_argument(
        "--github-repo",
        default=os.environ.get("GITHUB_REPOSITORY", ""),
        help="owner/name used to read the pull request and its issues.",
    )
    parser.add_argument("--report-file", help="Write the markdown report to this path.")
    parser.add_argument(
        "--planned-work-file",
        help="Write true or false: whether to set the planned work label.",
    )
    parser.add_argument(
        "--skip-pmd",
        action="store_true",
        help="Skip PMD. Used by tests. The review check runs PMD.",
    )
    args = parser.parse_args(argv)
    if args.self_test:
        if os.environ.get("REVIEW_READINESS_INSTALL_PMD", "1") != "0":
            ensure_pmd()
        self_test()
        return 0
    if not args.base or not args.head:
        parser.error("--base and --head are required")
    repo = str(Path(args.repo).resolve())
    return check(
        repo,
        args.base,
        args.head,
        skip_pmd=args.skip_pmd,
        pr_number=args.pr,
        repo_slug=args.github_repo or None,
        report_file=args.report_file,
        planned_work_file=args.planned_work_file,
    )


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except SystemExit:
        raise
    except Exception as exc:
        print(f"::error::Review readiness check failed: {exc}", file=sys.stderr)
        raise
