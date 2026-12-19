import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import release as r


class ReleaseTests(unittest.TestCase):
    commit = "c" * 40
    digest = "a" * 64

    def test_direct_and_candidate(self):
        self.assertEqual(r.plan("v1.2.3", "Release v1.2.3"), ("direct", "v1.2.3", "", ""))
        self.assertEqual(r.plan("rc.v1.2.3", ""), ("candidate", "v1.2.3", "", ""))
        self.assertEqual(r.plan("v1.2.3", f"Promote 123 {self.digest}"),
                         ("promote", "v1.2.3", "123", self.digest))
        for subject in ["Promote 123", "promote xyz", "Promote 12 " + "x" * 64]:
            with self.assertRaises(ValueError):
                r.plan("v1.2.3", subject)
        for tag in ["rc.v1", "v1.2.3/..", "v1.2.3;x", "rc.v1.2.3\n"]:
            with self.assertRaises(ValueError):
                r.plan(tag, "")

    def test_run_binding(self):
        data = dict(head_sha=self.commit, conclusion="success", event="push", path=r.WORKFLOW,
                    head_branch="rc.v1.2.3", repository={"full_name": r.REPO})
        r.check_run(data, "v1.2.3", self.commit)
        for key, wrong in dict(head_sha="b"*40, conclusion="failure", event="workflow_dispatch",
                               path="other.yml", head_branch="rc.v2.0.0", repository={}).items():
            with self.assertRaises(ValueError):
                r.check_run({**data, key: wrong}, "v1.2.3", self.commit)

    def test_complete_verified_set_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            for target in r.TARGETS:
                folder = base / f"{r.APP}-{target}"
                folder.mkdir()
                archive = folder / f"{r.APP}-v1.2.3-{target}.tar.gz"
                archive.write_bytes(target.encode())
                Path(str(archive) + ".sigstore.json").write_text("{}")
            with patch.object(r, "verify") as verify:
                files = r.packages(base, "v1.2.3")
                manifest = r.manifest(files, "rc.v1.2.3", self.commit)
                self.assertEqual(verify.call_count, len(r.TARGETS))
                self.assertIn(hashlib.sha256(target.encode()).hexdigest(), manifest)
                with self.assertRaises(ValueError):
                    r.check_digest(manifest, self.digest)
                verify.side_effect = ValueError("bad bundle")
                with self.assertRaises(ValueError):
                    r.manifest(files, "rc.v1.2.3", self.commit)
            extra = folder / "duplicate.tar.gz"
            extra.touch()
            with self.assertRaises(ValueError):
                r.packages(base, "v1.2.3")
            extra.unlink()
            archive.unlink()
            with self.assertRaises(ValueError):
                r.packages(base, "v1.2.3")

    def test_verifier_pins_both_identities(self):
        with patch("subprocess.run") as run:
            r.verify(Path("asset"), "rc.v1.2.3", self.commit)
            args = run.call_args.args[0]
            for flag, value in [("--source-ref", "refs/tags/rc.v1.2.3"),
                                ("--source-digest", self.commit), ("--signer-digest", self.commit),
                                ("--cert-identity", f"https://github.com/{r.REPO}/{r.WORKFLOW}@refs/tags/rc.v1.2.3")]:
                self.assertEqual(args[args.index(flag)+1], value)
            self.assertTrue(run.call_args.kwargs["check"])

    def test_candidate_then_promotion_and_transfer(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(r.os.environ), \
                patch.object(r, "verify") as verify, patch.object(r, "api") as api, \
                patch.object(r.sys, "argv", ["release.py", "assemble"]):
            previous = Path.cwd()
            self.addCleanup(r.os.chdir, previous)
            r.os.chdir(tmp)
            tag = "rc.v1.2.3"
            r.os.environ.update(GITHUB_REPOSITORY=r.REPO, GITHUB_SHA=self.commit,
                                GITHUB_REF_NAME=tag, GITHUB_REF="refs/tags/" + tag,
                                GITHUB_RUN_ID="123", GITHUB_STEP_SUMMARY="summary",
                                GITHUB_OUTPUT="output", RUNNER_TEMP=tmp,
                                MODE="candidate", RUN="", DIGEST="")
            commit = {"type": "commit", "sha": self.commit}
            api.return_value = {"object": commit}
            for target in r.TARGETS:
                folder = Path("packages") / f"{r.APP}-{target}"
                folder.mkdir(parents=True)
                archive = folder / f"{r.APP}-v1.2.3-{target}.tar.gz"
                archive.write_bytes(target.encode())
                Path(str(archive) + ".sigstore.json").write_text("{}")
            r.main()
            dest = Path("dist-release")
            self.assertFalse(dest.exists())
            subject = Path("summary").read_text().split("`")[-2]
            directive, run, digest = subject.split()
            self.assertEqual((directive, run), ("Promote", "123"))
            r.os.environ.update(GITHUB_REF_NAME="v1.2.3", GITHUB_REF="refs/tags/v1.2.3",
                                MODE="promote", RUN=run, DIGEST=digest)
            responses = {
                "git/ref/tags/v1.2.3": {"object": {"type": "tag", "sha": "a"*40}},
                "git/tags/" + "a"*40: {"object": commit, "message": subject + "\n"},
                "actions/runs/123": dict(head_sha=self.commit, conclusion="success",
                                         event="push", path=r.WORKFLOW, head_branch=tag,
                                         repository={"full_name": r.REPO}),
            }
            api.side_effect = responses.__getitem__
            r.main()
            self.assertEqual(verify.call_args.args[1:], (tag, self.commit))
            sums = dest / f"{r.APP}-v1.2.3-checksums.txt"
            self.assertEqual(hashlib.sha256(sums.read_bytes()).hexdigest(), digest)
            self.assertEqual(len(list(dest.glob("*.tar.gz"))), len(r.TARGETS))
            r.os.environ["TRANSFER"] = Path("output").read_text().strip().split("=")[1]
            r.sys.argv[1] = "publish"
            r.main()
            sums.write_text("changed")
            with self.assertRaises(ValueError):
                r.main()
