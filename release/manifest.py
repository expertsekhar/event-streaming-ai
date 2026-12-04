"""Create a SHA-256 manifest for a source release bundle.

Usage: python release/manifest.py --root . --output release/SHA256SUMS
The output excludes .git, virtual environments, caches, generated manifest and
local secrets. This is a source-file integrity manifest, not an SBOM.
"""
from __future__ import annotations

import argparse
import hashlib
from pathlib import Path

EXCLUDED_PARTS = {".git", ".venv", "venv", "__pycache__", ".pytest_cache"}
EXCLUDED_NAMES = {".env", "SHA256SUMS"}


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--output", type=Path, default=Path("SHA256SUMS"))
    args = parser.parse_args()
    root = args.root.resolve()
    output = args.output.resolve()
    files = []
    for path in sorted(root.rglob("*")):
        if not path.is_file() or path.resolve() == output:
            continue
        relative = path.relative_to(root)
        if any(part in EXCLUDED_PARTS for part in relative.parts):
            continue
        if path.name in EXCLUDED_NAMES or path.name.startswith(".env."):
            continue
        files.append((relative.as_posix(), sha256(path)))
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        "".join(f"{digest}  {name}\n" for name, digest in files),
        encoding="utf-8",
    )
    print(f"Wrote {len(files)} SHA-256 entries to {output}")


if __name__ == "__main__":
    main()
