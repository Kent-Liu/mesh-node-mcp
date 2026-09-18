"""Generate the third-party license list for the runtime environment.

Run it with the Python interpreter of the environment to describe, which must
contain only runtime dependencies (for example the image's /app/.venv built
with `uv sync --no-dev`):

    /app/.venv/bin/python scripts/gen_third_party_licenses.py \
        --output /licenses/THIRD_PARTY_LICENSES --license-dir /licenses/packages \
        --fallback-texts licenses/fallback

The output contains no timestamps or paths so that CI can compare it with the
committed THIRD_PARTY_LICENSES file. The script exits with status 1 when a
package has a license outside ALLOWED_LICENSES or no recognizable license, so a
new dependency with an unexpected license fails the build.

Some packages ship without their license text although their license requires
it in binary redistributions. Their texts are kept in the repository under
licenses/fallback/<package name>/, taken from the matching source release.

Only the standard library is used, because the runtime environment has no
development tools installed.
"""

from __future__ import annotations

import argparse
import re
import shutil
import sys
from importlib.metadata import Distribution, distributions
from pathlib import Path

PROJECT_NAME = "mesh-node-mcp"

ALLOWED_LICENSES = frozenset(
    {
        "Apache-2.0",
        "BSD-2-Clause",
        "BSD-3-Clause",
        "ISC",
        "MIT",
        "MIT-0",
        "MPL-2.0",
        "PSF-2.0",
        "Unlicense",
    }
)

# GPL code may be combined only through these packages; see the license
# section of README.md. Any other copyleft dependency needs a review first.
ALLOWED_GPL_PACKAGES = {"meshtastic": "GPL-3.0-only"}

# Packages whose metadata does not state an SPDX identifier. Each value was
# checked against the license file in the package's source repository.
LICENSE_OVERRIDES = {
    "protobuf": "BSD-3-Clause",
    "pyserial": "BSD-3-Clause",
}

# The combined work is distributed under the GPL, so its source must stay
# findable by exact version, not only through a package index.
SOURCE_TAG_URLS = {
    "meshtastic": "https://github.com/meshtastic/python/tree/{version}",
}

CLASSIFIER_LICENSES = {
    "License :: OSI Approved :: Apache Software License": "Apache-2.0",
    "License :: OSI Approved :: MIT License": "MIT",
    "License :: OSI Approved :: ISC License (ISCL)": "ISC",
    "License :: OSI Approved :: Mozilla Public License 2.0 (MPL 2.0)": "MPL-2.0",
    "License :: OSI Approved :: Python Software Foundation License": "PSF-2.0",
    "License :: OSI Approved :: GNU General Public License v3 (GPLv3)": "GPL-3.0-only",
}

SOURCE_URL_LABELS = ("source", "source code", "repository", "code", "github", "homepage")

LICENSE_FILE_PATTERN = re.compile(r"^(licen[cs]e|copying|notice|authors)", re.IGNORECASE)

SPDX_TOKEN = re.compile(r"[A-Za-z0-9.+-]+")
SPDX_OPERATORS = {"AND", "OR", "WITH"}


def normalize_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def license_of(dist: Distribution) -> str | None:
    name = normalize_name(dist.metadata["Name"])
    if name in LICENSE_OVERRIDES:
        return LICENSE_OVERRIDES[name]
    expression = dist.metadata.get("License-Expression")
    if expression:
        return expression.strip()
    for classifier in dist.metadata.get_all("Classifier") or []:
        if classifier in CLASSIFIER_LICENSES:
            return CLASSIFIER_LICENSES[classifier]
    # Older metadata puts either an identifier or the whole license text here.
    text = (dist.metadata.get("License") or "").strip()
    if text and "\n" not in text and SPDX_TOKEN.fullmatch(text.replace(" ", "")):
        return text
    return None


def license_problem(name: str, expression: str | None) -> str | None:
    if expression is None:
        return "no recognizable license in package metadata"
    identifiers = {
        token
        for token in SPDX_TOKEN.findall(expression.replace("(", " ").replace(")", " "))
        if token not in SPDX_OPERATORS
    }
    allowed = set(ALLOWED_LICENSES)
    if name in ALLOWED_GPL_PACKAGES:
        allowed.add(ALLOWED_GPL_PACKAGES[name])
    unexpected = sorted(identifiers - allowed)
    if unexpected:
        return f"unexpected license {', '.join(unexpected)}"
    return None


def source_urls(dist: Distribution, name: str, version: str) -> list[str]:
    urls: list[str] = []
    if name in SOURCE_TAG_URLS:
        urls.append(SOURCE_TAG_URLS[name].format(version=version))
    labelled: dict[str, str] = {}
    for entry in dist.metadata.get_all("Project-URL") or []:
        label, _, url = entry.partition(",")
        labelled.setdefault(label.strip().lower(), url.strip())
    repository = next((labelled[label] for label in SOURCE_URL_LABELS if label in labelled), None)
    repository = repository or dist.metadata.get("Home-page")
    if repository and repository not in urls:
        urls.append(repository)
    urls.append(f"https://pypi.org/project/{dist.metadata['Name']}/{version}/#files")
    return urls


def license_files(dist: Distribution) -> list[Path]:
    found = []
    for file in dist.files or []:
        parts = file.parts
        if not parts or not parts[0].endswith(".dist-info"):
            continue
        if "licenses" in parts[1:-1] or LICENSE_FILE_PATTERN.match(parts[-1]):
            found.append(Path(str(dist.locate_file(file))))
    return sorted(found)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate the third-party license list.")
    parser.add_argument("--output", required=True, type=Path, help="license list to write")
    parser.add_argument(
        "--license-dir", type=Path, help="directory to copy each package's license files into"
    )
    parser.add_argument(
        "--fallback-texts",
        type=Path,
        help="directory with license texts for packages that do not include them",
    )
    args = parser.parse_args(argv)

    packages: dict[str, Distribution] = {}
    for dist in distributions():
        name = normalize_name(dist.metadata["Name"])
        if name != PROJECT_NAME:
            packages.setdefault(name, dist)

    problems: list[str] = []
    entries: list[str] = []
    for name in sorted(packages):
        dist = packages[name]
        version = dist.version
        expression = license_of(dist)
        problem = license_problem(name, expression)
        if problem:
            problems.append(f"{name} {version}: {problem}")
        files = license_files(dist)
        fallback = args.fallback_texts / name if args.fallback_texts else None
        if not files and fallback and fallback.is_dir():
            files = sorted(path for path in fallback.iterdir() if path.is_file())
        lines = [
            f"{dist.metadata['Name']} {version}",
            f"  License: {expression or 'UNKNOWN'}",
            *(f"  Source:  {url}" for url in source_urls(dist, name, version)),
        ]
        if args.license_dir:
            target = args.license_dir / f"{name}-{version}"
            if files:
                target.mkdir(parents=True, exist_ok=True)
                for file in files:
                    shutil.copyfile(file, target / file.name)
                lines.append(f"  Texts:   packages/{target.name}/")
            else:
                problems.append(f"{name} {version}: no license text in the package or fallbacks")
                lines.append("  Texts:   not included in the package; see the source link")
        entries.append("\n".join(lines))

    header = (
        f"Third-party software used by {PROJECT_NAME}\n"
        "\n"
        "Python packages installed in the container image at runtime. The image\n"
        "also contains the Python interpreter and Debian packages from the\n"
        "python:3.13-slim base image, whose license notices are under\n"
        "/usr/share/doc and /usr/local/lib/python3.13/LICENSE.txt.\n"
        "\n"
        "In the container image, the license texts of each package are under\n"
        "/licenses/packages. This file is generated by\n"
        "scripts/gen_third_party_licenses.py; do not edit it by hand.\n"
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(header + "\n" + "\n\n".join(entries) + "\n", encoding="utf-8")

    for problem in problems:
        print(f"license check failed: {problem}", file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
