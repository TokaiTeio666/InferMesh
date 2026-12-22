#!/usr/bin/env python3
"""Fail when a Markdown file has a broken relative link or heading anchor."""

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent


def anchors(text):
    found = set()
    for line in text.splitlines():
        m = re.match(r"^(#{1,6})\s+(.*)$", line)
        if not m:
            continue
        title = m.group(2).strip().lower()
        title = re.sub(r"[^\w一-鿿\- ]", "", title).replace(" ", "-")
        found.add(title)
    return found


def main():
    bad = 0
    for path in ROOT.rglob("*.md"):
        if any(part in {".git", "target", "node_modules"} for part in path.parts):
            continue
        text = path.read_text(encoding="utf-8")
        local_anchors = anchors(text)
        for match in re.finditer(r"\]\(([^)]+)\)", text):
            target = match.group(1).strip()
            if target.startswith(("http://", "https://", "mailto:")):
                continue
            if target.startswith("#"):
                if target[1:] not in local_anchors:
                    print(f"BAD ANCHOR {path.relative_to(ROOT)}: {target}")
                    bad += 1
                continue
            file_part = target.split("#")[0]
            if not file_part:
                continue
            if not (path.parent / file_part).exists():
                print(f"BAD LINK {path.relative_to(ROOT)}: {target}")
                bad += 1
    print("links ok" if bad == 0 else f"{bad} broken link(s)")
    return 0 if bad == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
