"""Require the controller's complete production line and branch gate."""

import json
import re
import sys
from itertools import pairwise
from pathlib import Path

from export_rust_coverage import branch_records

NAMED_RUST_FUNCTION = re.compile(r"(?<![\w#])fn\s+(?:r#)?[^\W\d]")


def _cfg_item_end(source: str) -> int:
    """Return the 1-based line where a cfg(test) item ends."""
    state = "code"
    block_depth = 0
    raw_end = ""
    braces = 0
    body = False
    terminators = ";,"
    parentheses = brackets = 0
    line = 1
    index = 0
    while index < len(source):
        char = source[index]
        following = source[index : index + 2]
        if char == "\n":
            line += 1
        if state == "line_comment":
            if char == "\n":
                state = "code"
        elif state == "block_comment":
            if following == "/*":
                block_depth += 1
                index += 1
            elif following == "*/":
                block_depth -= 1
                index += 1
                if block_depth == 0:
                    state = "code"
        elif state == "string":
            if char == "\\":
                index += 1
            elif char == '"':
                state = "code"
        elif state == "raw_string":
            if source.startswith(raw_end, index):
                index += len(raw_end) - 1
                state = "code"
        else:
            raw = re.match(r"(?:b|c)?r(#+)?\"", source[index:])
            if raw:
                raw_end = '"' + (raw.group(1) or "")
                index += len(raw.group(0)) - 1
                state = "raw_string"
            elif following == "//":
                state = "line_comment"
                index += 1
            elif following == "/*":
                state = "block_comment"
                block_depth = 1
                index += 1
            elif char == '"':
                state = "string"
            elif char == "(":
                parentheses += 1
            elif char == ")":
                parentheses -= 1
            elif char == "[":
                brackets += 1
            elif char == "]":
                brackets -= 1
            elif (
                char == "f"
                and not body
                and parentheses == brackets == 0
                and NAMED_RUST_FUNCTION.match(source, index)
            ):
                # A named function can have commas in its generics, return type or where clause.
                terminators = ";"
            elif char == "{":
                body = True
                braces += 1
            elif char == "}" and body:
                braces -= 1
                if braces == 0:
                    return line
            elif (
                not body and parentheses == 0 and brackets == 0 and char in terminators
            ):
                return line
        index += 1
    return line


def get_test_only_ranges(filename: str) -> list[tuple[int, int]]:
    """Return source line ranges compiled only with Rust's test configuration."""
    try:
        lines = Path(filename).read_text(encoding="utf-8").splitlines()
    except OSError:
        return []
    ranges = []
    index = 0
    while index < len(lines):
        if not re.fullmatch(r"\s*#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]\s*", lines[index]):
            index += 1
            continue
        start = index + 1
        item = start
        while item < len(lines) and (
            not lines[item].strip() or lines[item].lstrip().startswith("#[")
        ):
            item += 1
        if item == len(lines):
            ranges.append((start, start))
            index += 1
            continue
        end = item + _cfg_item_end("\n".join(lines[item:]))
        ranges.append((start, end))
        index = end
    return ranges


def is_test_source(filename: str) -> bool:
    """Identify separately compiled Rust test sources outside production coverage."""
    path = "/" + filename.replace("\\", "/").lstrip("/")
    name = path.rsplit("/", 1)[-1]
    return (
        "/tests/" in path
        or name in {"fixture.rs", "tests.rs"}
        or name.endswith("_tests.rs")
    )


def coverage(report: Path) -> None:
    """Require every executable source line/branch, unioning duplicate LLVM instances."""
    data = json.loads(report.read_text(encoding="utf-8"))
    lines = {}
    branches = {}
    test_ranges_by_source = {}
    assert data["data"], "missing coverage instrumentation"
    for unit in data["data"]:
        code_regions = {
            (function["filenames"][region[5]], *region[:4])
            for function in unit.get("functions", [])
            for region in function["regions"]
            if region[7] == 0 and 0 < region[4] < 2**63 - 1
        }
        for source in unit["files"]:
            if is_test_source(source["filename"]):
                continue
            segments = source.get("segments", [])
            test_ranges = get_test_only_ranges(source["filename"])
            test_ranges_by_source[source["filename"]] = test_ranges
            if segments:
                assert not segments[-1][3] or segments[-1][5], (
                    "unterminated executable coverage segment"
                )
            for segment, following in pairwise(segments):
                assert segment[:2] <= following[:2], "unordered coverage segments"
                if not segment[3] or segment[5] or segment[:2] == following[:2]:
                    continue
                assert segment[2] >= 0, "invalid line execution count"
                # LLVM segments describe half-open source intervals. An end at
                # column 1 does not execute that next line; gap regions do not
                # turn comments/braces between code regions into requirements.
                end = following[0] - (following[1] == 1)
                for line in range(segment[0], end + 1):
                    if any(start <= line <= end for start, end in test_ranges):
                        continue
                    key = (source["filename"], line)
                    lines[key] = (
                        lines.get(key, False)
                        or segment[2] > 0
                        or (source["filename"], *segment[:2], *following[:2])
                        in code_regions
                    )
    for key, counts in branch_records(data):
        if is_test_source(key[0]) or any(
            start <= key[1] <= end for start, end in test_ranges_by_source[key[0]]
        ):
            continue
        arms = branches.setdefault(key, [False, False])
        for arm, count in enumerate(counts):
            assert count >= 0, f"invalid branch count: {key}"
            arms[arm] |= count > 0
    assert lines, "missing lines instrumentation"
    missing = [key for key, covered in lines.items() if not covered]
    assert not missing, f"production lines coverage below 100%: {missing}"
    assert branches, "missing branches instrumentation"
    missing = [key for key, arms in branches.items() if not all(arms)]
    assert not missing, f"production branch coverage below 100%: {missing}"


if __name__ == "__main__":
    coverage(Path(sys.argv[1]))
