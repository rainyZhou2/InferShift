import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tarfile
import zipfile

ROOT = Path(__file__).resolve().parents[1]
DIST = ROOT / "dist"


def digest(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def checksums(files: list[Path], base: Path) -> str:
    return "".join(f"{digest(path)}  {path.relative_to(base)}\n" for path in sorted(files))


def source_files() -> list[Path]:
    # Packaging also runs outside Git. Only include public docs and README assets.
    files = [ROOT / name for name in (
        "LICENSE", "README.md", "docs/README.zh-CN.md", "docs/THIRD_PARTY_NOTICES.txt",
        "Makefile", "Dockerfile", ".gitignore", ".dockerignore",
        "go.mod", "go.sum", "requirements-test.txt", ".github/workflows/verify.yml",
        "web/tsconfig.json", "web/index.html", "web/package.json", "web/package-lock.json")]
    for suffix in ("", "-en"):
        assets = ROOT / "docs/assets"
        files.extend(assets / f"console-{name}{suffix}.png"
                     for name in ("overview", "topology", "replay", "simulation"))
        files.extend(assets / f"console-{name}{suffix}.gif"
                     for name in ("walkthrough", "simulation"))
    for scope in ("cmd", "contracts", "deploy", "examples", "internal", "tests",
                  "tools", "workers", "sdk", "web/src", "web/tests"):
        for path in (ROOT / scope).rglob("*"):
            if path.is_file() and not any(part.startswith(".") or part == "__pycache__"
                                          for part in path.relative_to(ROOT).parts):
                files.append(path)
    for path in files:
        if path.is_symlink() or path.suffix.lower() in {
            ".env", ".key", ".pem", ".crt", ".pfx", ".p12", ".pyc", ".bak", ".db"
        }:
            raise ValueError(f"unexpected release input {path}")
        if path.suffix == ".md":
            for url in re.findall(r"\]\(([^)]+)\)", path.read_text()):
                target = url.split("#")[0]
                if target and ":" not in target and not (path.parent / target).exists():
                    raise ValueError(f"missing link {path} -> {target}")
    return sorted(files)


def verify_image(path: Path, tag: str, arch: str = "arm64", role: str = "control") -> None:
    required = {
        "control": {"console/index.html", "agent", "infershift", "router", "scale"},
        "bridge": {"opt/infershift/workers/"+name+".py" for name in
                   ("bridge", "reviews", "recovery_readback", "lifecycle", "outbox", "drain", "sources")},
        "site": {"opt/infershift/workers/"+name+".py" for name in
                 ("site", "site_events", "site_metrics", "site_transport", "site_mig", "sources")},
    }
    with tarfile.open(path) as archive:
        manifest = json.load(archive.extractfile("manifest.json"))
        if len(manifest) != 1 or tag not in manifest[0]["RepoTags"]:
            raise ValueError("unexpected image tag")
        platforms = json.load(archive.extractfile(manifest[0]["Config"]))
        if (platforms["os"], platforms["architecture"]) != ("linux", arch):
            raise ValueError(f"expected Linux {arch} image")
        names = set()
        for layer in manifest[0]["Layers"]:
            with tarfile.open(fileobj=archive.extractfile(layer)) as data:
                names.update(m.name.removeprefix("./") for m in data if m.isfile() and m.size > 0)
        if not required[role] <= names:
            raise ValueError("incomplete container image")
        if any("infershift-lab" in name for name in names):
            raise ValueError("unexpected lab executable")


def pack(path: Path, files: dict[str, Path], extra: dict[str, str]) -> None:
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for name, file in sorted(files.items()):
            if file.is_symlink():
                raise ValueError(f"unexpected symlink {file}")
            archive.write(file, name)
        for name, value in extra.items():
            entry = zipfile.ZipInfo(name)
            entry.create_system = 3
            entry.external_attr = (0o100755 if name.endswith(".command") else 0o100644) << 16
            archive.writestr(entry, value)
    with zipfile.ZipFile(path) as archive:
        if archive.testzip():
            raise ValueError(f"archive CRC failure {path}")
        for name, file in files.items():
            with archive.open(name) as member:
                if hashlib.file_digest(member, "sha256").hexdigest() != digest(file):
                    raise ValueError(f"archived content differs {file}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--tag", required=True)
    parser.add_argument("--arch", choices=("arm64", "amd64"), default="arm64")
    parser.add_argument("--bridge-tag")
    parser.add_argument("--site-tag")
    args = parser.parse_args()
    if bool(args.bridge_tag) != bool(args.site_tag):
        parser.error("provide both worker images")
    version = json.loads((ROOT / "web/package.json").read_text())["version"]
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+(?:-rc\.[0-9]+)?", version):
        parser.error("invalid version")
    stem = f"InferShift-{version}"
    image = DIST / f"{stem}-linux-{args.arch}.tar"
    verify_image(image, args.tag, args.arch)
    release = [image] + [DIST / f"{chart}-{version}.tgz"
                         for chart in ("infershift", "infershift-agent", "infershift-router", "infershift-bridge", "infershift-site")]
    if args.bridge_tag:
        for role, tag in (("bridge", args.bridge_tag), ("site", args.site_tag)):
            component = DIST / f"{stem}-{role}-linux-{args.arch}.tar"
            verify_image(component, tag, args.arch, role)
            release.append(component)
    bridge = DIST / f"{stem}-bridge.pyz"
    entry = "from workers.bridge import main\nraise SystemExit(main())\n"
    pack(bridge, {f"workers/{path.name}": path for path in (ROOT / "workers").glob("*.py")
                  if path.name != "__init__.py"},
         {"workers/__init__.py": "", "__main__.py": entry})
    release.append(bridge)
    for name in ("infershift_client", "infershift_site"):
        wheel = DIST / (name + "-" + version.replace("-rc.", "rc") + "-py3-none-any.whl")
        with zipfile.ZipFile(wheel) as pkg:
            if pkg.testzip():
                raise ValueError(f"invalid wheel {name}")
            sources = {p.name: p for p in (ROOT / "sdk").glob("*.py")} if name == "infershift_client" else {
                "workers/" + p.name: p for p in (ROOT / "workers").glob("*.py")}
            for filename, source_path in sources.items():
                if source_path.read_bytes() != pkg.read(filename):
                    raise ValueError(f"wheel out of sync with {filename}")
        release.append(wheel)
    scale = ROOT / "bin/scale"
    frozen = DIST / f"{stem}-synthetic.json"
    frozen.write_bytes(subprocess.check_output([scale, "-dump"], timeout=30))
    sample = json.loads(subprocess.check_output([scale, "-input", frozen], timeout=30))
    if (sample["PhysicalGPUs"] != 0 or sample["AssignedRPS"] != 100000
            or sample["Shards"] != 100 or sample["Status"] != "CANDIDATE"):
        raise ValueError("unexpected frozen example")
    release.append(frozen)
    files = source_files()
    sums = DIST / f"SHA256SUMS-{version}-source"
    sums.write_text(checksums(files, ROOT))
    source = DIST / f"{stem}-source.zip"
    pack(source, {"InferShift/" + str(f.relative_to(ROOT)): f for f in files}, {"InferShift/SHA256SUMS": sums.read_text()})
    print(f"Verified {len(files)} source files")
    lab = DIST / f"{stem}-macOS-arm64-lab.zip"
    assets = [ROOT / f for f in ("bin/infershift-lab", "docs/THIRD_PARTY_NOTICES.txt",
                                   "examples/control/bundle.json", "examples/control/arrivals.json")]
    assets.extend(p for p in (ROOT / "web/dist").rglob("*") if p.is_file())
    lab_files = {"InferShift-Lab/" + str(f.relative_to(ROOT)): f for f in assets}
    lab_files["InferShift-Lab/examples/control/scale-frozen.json"] = frozen
    pack(lab, lab_files, {
        "InferShift-Lab/Start.command": '#!/bin/zsh\ncd "$(dirname "$0")" || exit 1\nexec ./bin/infershift-lab -port 4185\n',
        "InferShift-Lab/使用说明.txt": "运行 Start.command 后打开 http://127.0.0.1:4185 。只使用本机合成数据，按 Ctrl+C 停止。分片复核可导入 examples/control/scale-frozen.json。若端口已占用，可指定其他端口运行 ./bin/infershift-lab -port 4183 。\n",
        "InferShift-Lab/SHA256SUMS": checksums(assets, ROOT) + f"{digest(frozen)}  examples/control/scale-frozen.json\n",
    })
    with zipfile.ZipFile(lab) as archive:
        for entry in ("Start.command", "bin/infershift-lab"):
            if not archive.getinfo("InferShift-Lab/" + entry).external_attr >> 16 & 0o111:
                raise ValueError(f"missing executable permission {entry}")
    linux = DIST / f"{stem}-linux-{args.arch}.zip"
    contents = {p.name: p for p in release}
    contents.update({str(p.relative_to(ROOT)): p for p in files})
    manifest = "".join(f"{digest(p)}  {name}\n" for name, p in sorted(contents.items()))
    pack(linux, contents, {"SHA256SUMS": manifest})
    products = release + [linux, lab, source, sums] + list(DIST.glob(f"console-{version}-*.png"))
    (DIST / f"SHA256SUMS-{version}").write_text(checksums(products, DIST))
    print(f"Verified {len(products)} deliverables for {version}")


if __name__ == "__main__":
    main()
