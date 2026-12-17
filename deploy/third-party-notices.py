"""Emit the notices file followed by the notices of the locked workspace graph."""
import json
from pathlib import Path
import subprocess

metadata = json.loads(subprocess.check_output(
    ["cargo", "metadata", "--locked", "--all-features", "--format-version", "1"]
))
print(Path("docs/compatibility/THIRD_PARTY_NOTICES.md").read_text())
for package in sorted(metadata["packages"], key=lambda p: (p["name"], p["version"])):
    if package["source"] is None:
        continue
    root = Path(package["manifest_path"]).parent
    print(f"\n## {package['name']} {package['version']}")
    print(package["license"] or package["license_file"])
    if package["authors"]:
        print(", ".join(package["authors"]))
    print(f"https://crates.io/crates/{package['name']}/{package['version']}")
    notices = {
        path for path in root.rglob("*")
        if path.is_file() and path.name.lower().startswith(
            ("license", "licence", "copying", "copyright", "notice", "unlicense")
        ) and path.suffix.lower() in ("", ".txt", ".md", ".rst", ".mit", ".apache")
    }
    if package["license_file"]:
        notices.add(root / package["license_file"])
    for path in sorted(notices):
        print(f"\n{path.relative_to(root)}\n")
        print(path.read_text(errors="replace"))
