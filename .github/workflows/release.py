"""Select and verify the exact archives approved for a release tag."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

APP = "dlgt"
REPO = "combinatrix-ai/" + APP
WORKFLOW = ".github/workflows/release.yml"
TARGETS = (
    "aarch64-apple-darwin",
    "x86_64-apple-darwin",
    "aarch64-unknown-linux-gnu",
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-musl",
    "x86_64-unknown-linux-musl",
)


def api(path):
    return json.loads(subprocess.check_output(["gh", "api", f"repos/{REPO}/{path}"]))


def tag_subject(tag, commit):
    obj = api(f"git/ref/tags/{tag}")["object"]
    subject = ""
    if obj["type"] == "tag":
        annotated = api("git/tags/" + obj["sha"])
        subject = annotated["message"].partition("\n")[0].strip()
        obj = annotated["object"]
    if obj["type"] != "commit" or obj["sha"] != commit:
        raise ValueError("tag must still point directly to the workflow commit")
    return subject


def plan(tag, subject):
    if not re.fullmatch(r"(rc\.)?v[0-9]+\.[0-9]+\.[0-9]+(?:-[a-zA-Z0-9.-]+)?(?:\+[a-zA-Z0-9.-]+)?", tag):
        raise ValueError("expected [rc.]vX.Y.Z")
    if tag.startswith("rc."):
        return "candidate", tag[3:], "", ""
    if subject.lower().startswith("promote"):
        match = re.fullmatch(r"Promote ([1-9][0-9]*) ([a-f0-9]{64})", subject)
        if not match:
            raise ValueError("expected Promote RUN_ID MANIFEST_SHA256")
        return "promote", tag, *match.groups()
    return "direct", tag, "", ""


def check_run(data, version, commit):
    if (data["head_sha"] != commit or data["conclusion"] != "success"
            or data["repository"].get("full_name") != REPO
            or data["event"] != "push" or data["path"] != WORKFLOW
            or data["head_branch"] != "rc." + version):
        raise ValueError("expected a successful candidate run at the release commit")


def packages(base, version):
    folders = {base / f"{APP}-{target}" for target in TARGETS}
    if set(base.iterdir()) != folders:
        raise ValueError("unexpected target set")
    files = []
    for folder in sorted(folders):
        target = folder.name.removeprefix(APP + "-")
        archive = folder / f"{APP}-{version}-{target}.tar.gz"
        expected = {archive, Path(str(archive) + ".sigstore.json")}
        if (folder.is_symlink() or set(folder.iterdir()) != expected
                or any(f.is_symlink() or not f.is_file() for f in expected)):
            raise ValueError(f"unexpected package contents for {target}")
        files.append(archive)
    return files


def verify(archive, tag, commit):
    ref = "refs/tags/" + tag
    subprocess.run([
        "gh", "attestation", "verify", str(archive), "--repo", REPO,
        "--bundle", str(archive) + ".sigstore.json",
        "--source-ref", ref, "--source-digest", commit,
        "--cert-identity", f"https://github.com/{REPO}/{WORKFLOW}@{ref}",
        "--signer-digest", commit,
    ], check=True)


def manifest(files, tag, commit):
    lines = []
    for archive in files:
        verify(archive, tag, commit)
        digest = hashlib.sha256(archive.read_bytes()).hexdigest()
        lines.append(f"{digest}  {archive.name}\n")
    return "".join(lines)


def check_digest(text, expected):
    digest = hashlib.sha256(text.encode()).hexdigest()
    if expected and digest != expected:
        raise ValueError("candidate manifest differs from the approved digest")
    return digest


def transfer_digest(directory):
    # Bind every file, including bundles and sidecars, across the job boundary.
    entries = {}
    for item in directory.iterdir():
        if item.is_symlink() or not item.is_file():
            raise ValueError("unexpected release entry")
        entries[item.name] = hashlib.sha256(item.read_bytes()).hexdigest()
    return hashlib.sha256(json.dumps(entries, sort_keys=True).encode()).hexdigest()


def main():
    env = os.environ
    tag, commit = env["GITHUB_REF_NAME"], env["GITHUB_SHA"]
    if env["GITHUB_REPOSITORY"] != REPO or env["GITHUB_REF"] != "refs/tags/" + tag:
        raise ValueError("unexpected repository or ref")
    plan(tag, "")
    mode, version, run, expected = plan(tag, tag_subject(tag, commit))
    if sys.argv[1] == "plan":
        if run:
            check_run(api("actions/runs/" + run), version, commit)
        with open(env["GITHUB_OUTPUT"], "a") as out:
            print(f"mode={mode}\nversion={version}\nrun={run}\ndigest={expected}", file=out)
        return
    if (mode, run, expected) != (env["MODE"], env["RUN"], env["DIGEST"]):
        raise ValueError("release tag changed after planning")
    if sys.argv[1] == "publish":
        if mode == "candidate" or transfer_digest(Path("dist-release")) != env["TRANSFER"]:
            raise ValueError("unverified release files")
        return
    if run:
        check_run(api("actions/runs/" + run), version, commit)
    files = packages(Path(env["RUNNER_TEMP"]) / "packages", version)
    source = version if mode == "direct" else "rc." + version
    text = manifest(files, source, commit)
    digest = check_digest(text, expected)
    if mode == "candidate":
        with open(env["GITHUB_STEP_SUMMARY"], "a") as out:
            print(f"Commit `{commit}`\n\n```\n{text}```\n", file=out)
            print(f"Tag {version} subject: `Promote {env['GITHUB_RUN_ID']} {digest}`", file=out)
        return

    dest = Path("dist-release")
    dest.mkdir()
    for archive, line in zip(files, text.splitlines(), strict=True):
        shutil.copyfile(archive, dest / archive.name)
        bundle = Path(str(archive) + ".sigstore.json")
        shutil.copyfile(bundle, dest / bundle.name)
        (dest / (archive.name + ".sha256")).write_text(line + "\n")
    (dest / f"{APP}-{version}-checksums.txt").write_text(text)


    with open(env["GITHUB_OUTPUT"], "a") as out:
        print(f"transfer={transfer_digest(dest)}", file=out)


if __name__ == "__main__":
    main()
