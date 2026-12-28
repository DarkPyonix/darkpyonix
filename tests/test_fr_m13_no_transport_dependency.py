"""FR-M13: the core is transport-agnostic; the manager workspace depends on no letify or pkarr crate."""
from __future__ import annotations

import os
import re

from conftest import REPO, SCRATCH

MANAGER = os.path.join(REPO, "darkpyonix", "manager")
FORBIDDEN = re.compile(r"^(letify.*|pkarr)$")


def _manifests():
    for root, dirs, files in os.walk(MANAGER):
        dirs[:] = [d for d in dirs if d not in ("target", ".git")]
        if "Cargo.toml" in files:
            yield os.path.join(root, "Cargo.toml")


def _manifest_dependencies(path):
    """Crate names in every dependency table, including `package = "..."` renames."""
    names = set()
    section = None
    with open(path, encoding="utf-8") as f:
        for raw in f:
            line = raw.split("#", 1)[0].strip()
            header = re.match(r"^\[+([^\]]+)\]+$", line)
            if header:
                section = header.group(1).strip()
                table = re.match(r"^(?:.*\.)?(?:dev-|build-)?dependencies\.([A-Za-z0-9_-]+)$", section)
                if table:
                    names.add(table.group(1))
                continue
            if section and re.search(r"(^|\.)(dev-|build-)?dependencies$", section):
                key = re.match(r"^([A-Za-z0-9_-]+)\s*=", line)
                if key:
                    names.add(key.group(1))
            pkg = re.search(r'package\s*=\s*"([^"]+)"', line)
            if pkg and section and "dependencies" in section:
                names.add(pkg.group(1))
    return names


def _lock_packages(path):
    with open(path, encoding="utf-8") as f:
        return set(re.findall(r'^name\s*=\s*"([^"]+)"', f.read(), re.M))


def test_fr_m13_manager_workspace_has_no_letify_or_pkarr_dependency():
    manifests = list(_manifests())
    assert os.path.join(MANAGER, "Cargo.toml") in manifests
    found = {}
    for path in manifests:
        bad = sorted(n for n in _manifest_dependencies(path) if FORBIDDEN.match(n.replace("_", "-")))
        if bad:
            found[os.path.relpath(path, REPO)] = bad
    lock = os.path.join(MANAGER, "Cargo.lock")
    assert os.path.exists(lock)
    packages = _lock_packages(lock)
    assert "serde" in packages or len(packages) > 10, "Cargo.lock parsed no packages"
    bad = sorted(n for n in packages if FORBIDDEN.match(n.replace("_", "-")))
    if bad:
        found[os.path.relpath(lock, REPO)] = bad
    assert not found, "FR-M13: letify/pkarr crates in the manager workspace: %r" % found


def test_fr_m13_the_check_sees_a_forbidden_dependency():
    folder = os.path.join(SCRATCH, "fr_m13")
    os.makedirs(folder, exist_ok=True)
    manifest = os.path.join(folder, "Cargo.toml")
    with open(manifest, "w", encoding="utf-8") as f:
        f.write('[dependencies]\nserde = "1"\nlink = { package = "letify-link", version = "0.1" }\n'
                '[target.\'cfg(unix)\'.dependencies.pkarr]\nversion = "2"\n')
    names = _manifest_dependencies(manifest)
    assert {"letify-link", "pkarr"} <= names
