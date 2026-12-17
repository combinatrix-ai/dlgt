"""Integration reproducers for the terminal-less re-check regressions."""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path


REPO = Path(__file__).resolve().parents[1]
BIN = REPO / "target/debug/dlgt"
# What a provider's stdin pipe holds before a write finds no room: macOS grows
# a pipe up to this size, and Linux makes each pipe this large.
PIPE_CAPACITY = 65_536


def group_stopped(pgid: int, timeout: float = 5) -> bool:
    """Wait until no process of the group `pgid` is still running."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.killpg(pgid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            if sys.platform == "darwin":
                # Darwin refuses to signal a group whose members have all exited
                # but are not reaped yet.
                return True
            raise
        time.sleep(0.05)
    return False


class Harness:
    def __init__(self, daemon_env: dict | None = None) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="dlgt-recheck-"))
        self.home = self.root / "home"
        self.home.mkdir()
        self.environment = {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(self.home),
            "USER": os.environ.get("USER", "test"),
            "TERM": "xterm",
            "DLGT_HOME": str(self.root / "dlgt"),
            "DLGT_CONFIG": str(self.root / "missing-config.toml"),
            "DLGT_CLAUDE_BIN": str(REPO / "tests/fixtures/fake-claude.sh"),
            "DLGT_CODEX_BIN": str(REPO / "tests/fixtures/fake-codex.sh"),
            "TMPDIR": str(self.root),
        }
        self.daemon_env = dict(self.environment, **(daemon_env or {}))
        self.log = (self.root / "daemon.log").open("w")
        self.server = subprocess.Popen(
            [str(BIN), "server", "--foreground"],
            env=self.daemon_env,
            stdout=self.log,
            stderr=self.log,
        )
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            sockets = list((self.root / "dlgt/run").glob("*/dlgt.sock"))
            # The socket file exists from bind(); connecting proves listen().
            if sockets and self.accepts(sockets[0]):
                self.socket_path = sockets[0]
                break
            if self.server.poll() is not None:
                raise RuntimeError((self.root / "daemon.log").read_text())
            time.sleep(0.01)
        else:
            raise RuntimeError("daemon socket did not appear")

    @staticmethod
    def accepts(path: Path) -> bool:
        with socket.socket(socket.AF_UNIX) as probe:
            try:
                probe.connect(str(path))
            except (ConnectionRefusedError, FileNotFoundError):
                return False
        return True

    def pending(self, method: str, params: dict, timeout: float = 45) -> socket.socket:
        connection = socket.socket(socket.AF_UNIX)
        connection.settimeout(timeout)
        connection.connect(str(self.socket_path))
        frame = json.dumps({"id": "recheck", "method": method, "params": params})
        connection.sendall((frame + "\n").encode())
        return connection

    @staticmethod
    def receive(connection: socket.socket) -> dict:
        with connection, connection.makefile("r", encoding="utf-8") as reader:
            return json.loads(reader.readline())

    def rpc(self, method: str, params: dict, timeout: float = 45) -> dict:
        return self.receive(self.pending(method, params, timeout))

    def provider_env(self, extra: dict | None = None) -> dict:
        result = dict(self.environment)
        result.update(extra or {})
        return result

    def create(self, harness: str, prompt: str, extra: dict | None = None, **params) -> dict:
        request = {
            "title": "recheck regression",
            "harness": harness,
            "cwd": str(self.root),
            "environment": self.provider_env(extra),
            "request_id": f"recheck-{time.time_ns()}",
            "prompt": prompt,
            **params,
        }
        return self.rpc("session.create", request)

    def state(self, session: str) -> dict:
        return self.rpc("session.read", {"session": session})["result"]

    def wait_state(self, session: str, expected: str, timeout: float = 5) -> dict:
        deadline = time.monotonic() + timeout
        latest = {}
        while time.monotonic() < deadline:
            latest = self.state(session)
            if latest["session"]["state"] == expected:
                return latest
            time.sleep(0.005)
        raise AssertionError(f"{session} did not reach {expected}: {latest}")

    def stop_provider_pid_file(self, path: Path) -> None:
        if path.exists():
            pid = int(path.read_text().strip())
            for sig in (signal.SIGCONT, signal.SIGKILL):
                try:
                    os.kill(pid, sig)
                except ProcessLookupError:
                    break

    def close(self) -> None:
        for path in self.root.glob("*.pid"):
            self.stop_provider_pid_file(path)
        try:
            if self.server.poll() is None:
                try:
                    self.rpc("server.stop", {}, timeout=2)
                except (OSError, TimeoutError, json.JSONDecodeError):
                    pass
                self.server.wait(timeout=3)
        except (subprocess.TimeoutExpired, OSError):
            self.server.kill()
            self.server.wait(timeout=3)
        self.log.close()
        import shutil

        shutil.rmtree(self.root, ignore_errors=True)


class RecheckRegressions(unittest.TestCase):
    def setUp(self) -> None:
        self.harness = Harness()

    def tearDown(self) -> None:
        self.harness.close()

    def test_auth_env_reads_the_launch_environment_in_both_directions(self) -> None:
        h = Harness(daemon_env={"ANTHROPIC_API_KEY": "daemon-key"})
        try:
            from_daemon = h.create("claude", "daemon-key-must-not-show")
            from_launch = h.create("claude", "launch-key-must-show", {"ANTHROPIC_API_KEY": "launch-key"})
            for response in (from_daemon, from_launch):
                if "result" in response:
                    h.rpc("session.stop", {"session": response["result"]["session"]["id"], "force": True})
        finally:
            h.close()
        self.assertEqual(
            (
                from_daemon["result"]["session"]["auth_env"],
                "warning" in from_daemon["result"],
                from_launch["result"]["session"]["auth_env"],
                "ANTHROPIC_API_KEY" in from_launch["result"].get("warning", ""),
            ),
            ([], False, ["ANTHROPIC_API_KEY"], True),
            {"daemon_key_only": from_daemon, "launch_key": from_launch},
        )
        self.assertNotIn("launch-key", json.dumps(from_launch))

    def test_managed_permission_options_return_invalid_argument_over_rpc(self) -> None:
        h = self.harness
        claude_args = h.root / "claude-args.log"
        codex_args = h.root / "codex-args.log"
        for harness, option in [
            ("claude", "permission-mode=manual"),
            ("codex", 'profiles.wide.approval_policy="never"'),
        ]:
            with self.subTest(harness=harness, option=option):
                response = h.rpc(
                    "session.create",
                    {
                        "title": "invalid option",
                        "harness": harness,
                        "cwd": str(h.root),
                        "environment": h.provider_env(
                            {
                                "DLGT_FAKE_ARGS_FILE": str(claude_args),
                                "DLGT_FAKE_CODEX_LOG": str(codex_args),
                            }
                        ),
                        "request_id": f"invalid-{harness}",
                        "prompt": "should-not-launch",
                        "approvals": "ask",
                        "harness_options": [option],
                    },
                )
                self.assertEqual(response.get("error", {}).get("code"), "INVALID_ARGUMENT", response)
                self.assertIn(option.split("=")[0], response["error"]["message"])
        self.assertFalse(claude_args.exists() and claude_args.stat().st_size)
        self.assertFalse(codex_args.exists() and codex_args.stat().st_size)
        self.assertFalse((h.home / ".claude.json").exists(), "Claude workspace trust ran before validation")
        self.assertFalse((h.home / ".codex" / "config.toml").exists(), "Codex workspace trust ran before validation")

    def test_managed_permission_option_returns_invalid_argument_from_cli(self) -> None:
        h = self.harness
        args_file = h.root / "claude-cli-args.log"
        process = subprocess.run(
            [
                str(BIN),
                "new",
                "--title",
                "invalid CLI option",
                "--harness",
                "claude",
                "--cwd",
                str(h.root),
                "--request-id",
                "invalid-cli-option",
                "--approvals",
                "ask",
                "--harness-option",
                "permission-mode=manual",
                "--",
                "must not launch",
            ],
            env=h.provider_env({"DLGT_FAKE_ARGS_FILE": str(args_file)}),
            check=False,
            capture_output=True,
            text=True,
        )
        response = json.loads(process.stdout)
        self.assertNotEqual(process.returncode, 0, response)
        self.assertEqual(response.get("error", {}).get("code"), "INVALID_ARGUMENT", response)
        self.assertIn("permission-mode", response["error"]["message"])
        self.assertFalse(args_file.exists() and args_file.stat().st_size)

    def test_profile_parser_error_has_path_location_and_no_source_excerpt(self) -> None:
        h = self.harness
        config = h.root / "profiles.toml"
        secret = "profile-config-secret-value"
        config.write_text(f'token = "{secret}"\nthis is not TOML\n')
        environment = dict(h.environment, DLGT_CONFIG=str(config))
        process = subprocess.run(
            [str(BIN), "rpc", "--stdio"],
            input='{"id":"profiles","method":"profile.list"}\n',
            env=environment,
            check=False,
            capture_output=True,
            text=True,
        )
        response = json.loads(process.stdout)
        message = response.get("error", {}).get("message", "")

        self.assertIn(str(config), message)
        self.assertIn("2:", message)
        self.assertNotIn(secret, process.stdout + process.stderr)
        self.assertNotIn("this is not TOML", process.stdout + process.stderr)

    def test_provider_config_error_has_path_location_and_no_source_excerpt(self) -> None:
        h = self.harness
        codex_home = h.home / ".codex"
        codex_home.mkdir()
        config = codex_home / "config.toml"
        secret = "provider-config-secret-value"
        config.write_text(f'token = "{secret}"\nthis is not TOML\n')

        response = h.create("codex", "provider config must fail before launch")
        message = response.get("error", {}).get("message", "")

        self.assertEqual(response.get("error", {}).get("code"), "INVALID_ARGUMENT", response)
        self.assertIn(str(config), message)
        self.assertIn("2:", message)
        self.assertNotIn(secret, json.dumps(response))
        self.assertNotIn("this is not TOML", json.dumps(response))

    def test_codex_ambiguous_write_timeout_fails_closed_for_waiting_duplicate(self) -> None:
        h = self.harness
        pid_file = h.root / "codex.pid"
        log_file = h.root / "codex.log"
        response = h.create(
            "codex",
            "form",
            {"DLGT_FAKE_CODEX_PID_FILE": str(pid_file), "DLGT_FAKE_CODEX_LOG": str(log_file)},
            approvals="ask",
        )
        session = response["result"]["session"]["id"]
        h.wait_state(session, "blocked")
        provider_pid = int(pid_file.read_text().strip())
        os.kill(provider_pid, signal.SIGSTOP)
        answer = {
            "session": session,
            "request": "r1",
            "decision": "json",
            "json": {"name": "A" * 300_000, "count": 1},
        }
        first = h.pending("session.answer", answer)
        time.sleep(0.1)
        duplicate = h.pending("session.answer", answer)
        first_response = h.receive(first)
        state = h.state(session)
        try:
            os.kill(provider_pid, signal.SIGCONT)
        except ProcessLookupError:
            pass
        duplicate_response = h.receive(duplicate)

        self.assertEqual(first_response.get("error", {}).get("code"), "REQUEST_DELIVERY_FAILED")
        self.assertEqual(state["session"]["state"], "failed", state)
        self.assertEqual(state["requests"], [], "failed Requests are no longer answerable")
        self.assertEqual(
            (state.get("result") or {}).get("error", {}).get("code"),
            "REQUEST_DELIVERY_FAILED",
            state,
        )
        self.assertEqual(
            duplicate_response.get("error", {}).get("code"), "REQUEST_DELIVERY_FAILED",
            duplicate_response,
        )
        time.sleep(0.1)
        provider_responses = [
            line for line in log_file.read_text().splitlines()
            if '"id":"srv-1"' in line and '"result"' in line
        ] if log_file.exists() else []
        self.assertEqual(provider_responses, [], "timed-out answer bytes reached the provider")

    def test_restart_drops_old_answer_delivery_failure(self) -> None:
        h = self.harness
        pid_file = h.root / "claude.pid"
        response = h.create(
            "claude", "ask", {"DLGT_FAKE_PID_FILE": str(pid_file)}, approvals="ask"
        )
        session = response["result"]["session"]["id"]
        h.wait_state(session, "blocked")
        os.kill(int(pid_file.read_text().strip()), signal.SIGSTOP)
        answer = h.pending(
            "session.answer",
            {"session": session, "request": "r1", "decision": "deny", "message": "x" * 300_000},
        )
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            if h.state(session)["requests"][0]["answer_state"] == "sending":
                break
            time.sleep(0.005)
        restarted = h.rpc(
            "session.restart",
            {
                "session": session,
                "environment": h.provider_env(),
                "startup_timeout_ms": 2_000,
            },
        )
        answer_response = h.receive(answer)
        state = h.state(session)

        self.assertIn("result", restarted, restarted)
        self.assertNotEqual(state["session"]["state"], "failed", state)
        self.assertNotEqual(answer_response.get("error", {}).get("code"), "LAUNCH_FAILED")
        self.assertEqual(state["requests"], [], state)
        # The withdrawn old-provider attempt settled without affecting the
        # replacement Session: the same answer again is refused at once
        # instead of waiting for an attempt nobody will finish.
        again = h.rpc(
            "session.answer",
            {"session": session, "request": "r1", "decision": "deny", "message": "x" * 300_000},
            timeout=10,
        )
        self.assertEqual(again.get("error", {}).get("code"), "REQUEST_FAILED", again)

    def test_an_old_answer_failure_never_strands_the_replacement_blocked(self) -> None:
        self.harness.close()
        self.harness = Harness({"DLGT_TEST_PAUSE_BEFORE_ANSWER_DELIVERY_MS": "3000"})
        h = self.harness
        session = h.create("claude", "ask", approvals="ask")["result"]["session"]["id"]
        h.wait_state(session, "blocked")
        answer = h.pending("session.answer", {"session": session, "request": "r1", "decision": "allow"})
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            if h.state(session)["requests"][0]["answer_state"] == "sending":
                break
            time.sleep(0.005)
        restarted = h.rpc(
            "session.restart",
            {"session": session, "environment": h.provider_env(), "startup_timeout_ms": 2_000},
        )
        self.assertIn("result", restarted, restarted)
        # The replacement opens r2 and withdraws it while the answer to r1 is
        # still on its way to the replaced process.
        sent = h.rpc("session.send", {"session": session, "request_id": "withdraw", "prompt": "withdraw"})
        self.assertIn("result", sent, sent)
        h.wait_state(session, "busy")

        answered = h.receive(answer)
        state = h.state(session)
        self.assertEqual(answered.get("error", {}).get("code"), "REQUEST_DELIVERY_FAILED", answered)
        self.assertEqual((state["session"]["state"], state["requests"]), ("busy", []), state)
        steer = h.rpc(
            "session.send",
            {"session": session, "request_id": "steer", "prompt": "go on", "steer": True},
        )
        self.assertIn("result", steer, steer)
        settled = h.wait_state(session, "idle")
        self.assertEqual(settled["execution_seq"], 2, settled)

    def wait_answer_sending(self, session: str, request: str) -> None:
        h = self.harness
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            if any(
                listed["id"] == request and listed["answer_state"] == "sending"
                for listed in h.state(session)["requests"]
            ):
                return
            time.sleep(0.005)
        raise AssertionError(f"the answer to {request} never started")

    def wait_listed(self, session: str, request: str) -> None:
        h = self.harness
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            if any(listed["id"] == request for listed in h.state(session)["requests"]):
                return
            time.sleep(0.005)
        raise AssertionError(f"{request} was never listed")

    def test_an_answer_to_a_withdrawn_request_never_answers_a_later_one_under_its_id(self) -> None:
        self.harness.close()
        self.harness = Harness({"DLGT_TEST_PAUSE_BEFORE_ANSWER_DELIVERY_MS": "2000"})
        h = self.harness
        log = h.root / "codex.log"
        withdraw = h.root / "withdraw"
        extra = {
            "DLGT_FAKE_CODEX_LOG": str(log),
            "DLGT_FAKE_SERVER_REQUEST_ID": "srv-shared",
            "DLGT_FAKE_WITHDRAW_FILE": str(withdraw),
        }
        session = h.create("codex", "ask-first", extra, approvals="ask")["result"]["session"]["id"]
        h.wait_state(session, "blocked")
        stale = h.pending("session.answer", {"session": session, "request": "r1", "decision": "allow"})
        self.wait_answer_sending(session, "r1")
        # Codex withdraws r1 while its answer waits to be written, ends the
        # turn, and asks again under the same request ID in the next one.
        withdraw.touch()
        h.wait_state(session, "idle")
        sent = h.rpc("session.send", {"session": session, "request_id": "second", "prompt": "ask-second"})
        self.assertIn("result", sent, sent)
        blocked = h.wait_state(session, "blocked")
        self.assertEqual([listed["id"] for listed in blocked["requests"]], ["r2"], blocked)
        refused = h.rpc("session.send", {"session": session, "request_id": "third", "prompt": "third"})
        error = refused.get("error", {})
        self.assertEqual((error.get("code"), error.get("request_ids")), ("SESSION_BLOCKED", ["r2"]), refused)
        self.assertIn(" r2 ", error.get("action", ""), refused)

        answered = h.receive(stale)
        self.assertEqual(answered.get("error", {}).get("code"), "REQUEST_DELIVERY_FAILED", answered)
        state = h.state(session)
        self.assertEqual(
            (state["session"]["state"], [listed["id"] for listed in state["requests"]]),
            ("blocked", ["r2"]),
            state,
        )
        decisions = [line for line in log.read_text().splitlines() if '"result":{"decision"' in line]
        self.assertEqual(decisions, [], "the answer to r1 reached Codex as the answer to r2")

        allow = {"session": session, "request": "r2", "decision": "allow"}
        self.assertIn("result", h.rpc("session.answer", allow))
        self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "allowed")
        replayed = h.rpc("session.answer", allow)
        self.assertTrue(replayed.get("result", {}).get("replayed"), replayed)

    def answer_withdrawn_while_queued(self, answer: dict) -> tuple[str, list[str]]:
        """Give r2 `answer` while Codex reads nothing of the large answer to
        the form r1 before it; Codex then withdraws r2 and asks again under
        its request ID as r3 before it reads on. Returns the Session and the
        lines Codex read before r3 was answered."""
        h = self.harness
        log = h.root / "codex.log"
        withdraw = h.root / "withdraw"
        resume = h.root / "resume"
        extra = {
            "DLGT_FAKE_CODEX_LOG": str(log),
            "DLGT_FAKE_SERVER_REQUEST_ID": "srv-shared",
            "DLGT_FAKE_QUEUE_WITHDRAW": str(withdraw),
            "DLGT_FAKE_QUEUE_RESUME": str(resume),
        }
        session = h.create("codex", "queue", extra, approvals="ask")["result"]["session"]["id"]
        self.wait_listed(session, "r2")
        form = {"session": session, "request": "r1", "decision": "json", "json": {"name": "A" * 1_000_000}}
        large = h.pending("session.answer", form)
        self.wait_answer_sending(session, "r1")
        time.sleep(0.1)
        queued = h.pending("session.answer", dict(answer, session=session, request="r2"))
        self.wait_answer_sending(session, "r2")
        time.sleep(0.3)
        withdraw.touch()
        self.wait_listed(session, "r3")
        resume.touch()

        self.assertEqual(h.receive(large).get("result", {}).get("request", {}).get("id"), "r1")
        answered = h.receive(queued)
        self.assertEqual(answered.get("error", {}).get("code"), "REQUEST_DELIVERY_FAILED", answered)
        state = h.state(session)
        self.assertEqual(
            (state["session"]["state"], [listed["id"] for listed in state["requests"]]),
            ("blocked", ["r3"]),
            state,
        )
        read = log.read_text().splitlines()
        allow = {"session": session, "request": "r3", "decision": "allow"}
        self.assertIn("result", h.rpc("session.answer", allow))
        self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "allowed")
        return session, read

    def test_an_answer_withdrawn_while_queued_never_answers_a_request_asked_again_under_its_id(self) -> None:
        _, read = self.answer_withdrawn_while_queued({"decision": "allow"})
        decisions = [line for line in read if '"result":{"decision"' in line]
        self.assertEqual(decisions, [], "the answer to r2 reached Codex as the answer to r3")

    def test_a_denial_reason_withdrawn_while_queued_never_steers_the_turn(self) -> None:
        _, read = self.answer_withdrawn_while_queued({"decision": "deny", "message": "R" * 2_097_152})
        steers = [line[:120] for line in read if '"method":"turn/steer"' in line]
        self.assertEqual(steers, [], "the withdrawn denial's reason reached Codex")

    def unread_input(self, probe: Path) -> int:
        """Ask the fake provider how many bytes wait unread on its stdin."""
        ask = Path(f"{probe}.ask")
        ask.touch()
        deadline = time.monotonic() + 2
        while ask.exists():
            if time.monotonic() > deadline:
                raise AssertionError("the provider never reported its unread input")
            time.sleep(0.005)
        return int(probe.read_text())

    def fill_the_pipe(self, session: str, probe: Path, request: str, answer, rendered) -> None:
        """Answer `request` with `answer(text)`, which the provider reads as
        the line `rendered(text)`, its `text` sized so the line ends at the
        last byte the provider's stdin pipe holds: the next line finds no
        room for its first byte."""
        h = self.harness
        framing = len(json.dumps(rendered(""), separators=(",", ":"))) + 1
        text = "A" * (PIPE_CAPACITY - self.unread_input(probe) - framing)
        filled = h.rpc("session.answer", dict(answer(text), session=session, request=request), timeout=5)
        self.assertEqual(filled.get("result", {}).get("request", {}).get("id"), request, filled)
        self.assertEqual(self.unread_input(probe), PIPE_CAPACITY, "the answer did not exactly fill the pipe")

    def answer_withdrawn_from_a_full_pipe(self, session: str, request: str, answer: dict, withdraw: Path, withdrawn) -> None:
        """Answer `request` with `answer` while the provider's stdin pipe is
        full, then have the provider withdraw it through `withdraw` and wait
        for `withdrawn()`: the answer is refused while the provider still
        reads nothing."""
        h = self.harness
        queued = h.pending("session.answer", dict(answer, session=session, request=request), timeout=5)
        self.wait_answer_sending(session, request)
        # The writer has long found no room for the answer's first byte.
        time.sleep(0.3)
        withdraw.touch()
        withdrawn()
        try:
            answered = h.receive(queued)
        except TimeoutError:
            self.fail(f"the answer to {request} still waits for room in the pipe after its withdrawal")
        self.assertEqual(answered.get("error", {}).get("code"), "REQUEST_DELIVERY_FAILED", answered)

    def codex_answer_withdrawn_from_a_full_pipe(self, answer: dict) -> list[str]:
        """Give r2 `answer` once the answer to the form r1 left Codex's stdin
        pipe full; Codex then withdraws r2 and asks again under its request
        ID as r3 before it reads on. Returns the lines Codex read by the time
        the answer to r3 ended the turn."""
        h = self.harness
        log, probe = h.root / "codex.log", h.root / "unread"
        withdraw, resume = h.root / "withdraw", h.root / "resume"
        extra = {
            "DLGT_FAKE_CODEX_LOG": str(log),
            "DLGT_FAKE_SERVER_REQUEST_ID": "srv-shared",
            "DLGT_FAKE_QUEUE_WITHDRAW": str(withdraw),
            "DLGT_FAKE_QUEUE_RESUME": str(resume),
            "DLGT_FAKE_UNREAD": str(probe),
        }
        session = h.create("codex", "queue", extra, approvals="ask")["result"]["session"]["id"]
        self.wait_listed(session, "r2")
        # The turn's first thread/read waits unread; the next comes only once
        # it has gone five seconds unanswered.
        deadline = time.monotonic() + 2
        while self.unread_input(probe) == 0:
            self.assertLess(time.monotonic(), deadline, "the turn's thread/read was never written")
            time.sleep(0.01)
        self.fill_the_pipe(
            session,
            probe,
            "r1",
            lambda text: {"decision": "json", "json": {"name": text}},
            lambda text: {"id": "form-queue", "result": {"action": "accept", "content": {"name": text}}},
        )
        self.answer_withdrawn_from_a_full_pipe(session, "r2", answer, withdraw, lambda: self.wait_listed(session, "r3"))
        resume.touch()

        state = h.state(session)
        self.assertEqual(
            (state["session"]["state"], [listed["id"] for listed in state["requests"]]),
            ("blocked", ["r3"]),
            state,
        )
        allow = {"session": session, "request": "r3", "decision": "allow"}
        self.assertIn("result", h.rpc("session.answer", allow))
        self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "allowed")
        return log.read_text().splitlines()

    def test_an_answer_withdrawn_while_the_codex_pipe_is_full_never_answers_a_request_asked_again_under_its_id(
        self,
    ) -> None:
        read = self.codex_answer_withdrawn_from_a_full_pipe({"decision": "allow"})
        decisions = [line for line in read if '"result":{"decision"' in line]
        self.assertEqual(len(decisions), 1, "the answer to r2 reached Codex as well as the answer to r3")

    def test_a_denial_reason_withdrawn_while_the_codex_pipe_is_full_never_steers_the_turn(self) -> None:
        read = self.codex_answer_withdrawn_from_a_full_pipe({"decision": "deny", "message": "R" * 2_097_152})
        steers = [line[:120] for line in read if '"method":"turn/steer"' in line]
        self.assertEqual(steers, [], "the withdrawn denial's reason reached Codex")

    def test_an_answer_withdrawn_while_the_claude_pipe_is_full_never_answers_a_request_asked_again_under_its_id(
        self,
    ) -> None:
        h = self.harness
        log, probe = h.root / "responses.log", h.root / "unread"
        withdraw, resume = h.root / "withdraw", h.root / "resume"
        extra = {
            "DLGT_FAKE_RESPONSE_LOG": str(log),
            "DLGT_FAKE_QUEUE_WITHDRAW": str(withdraw),
            "DLGT_FAKE_QUEUE_RESUME": str(resume),
            "DLGT_FAKE_UNREAD": str(probe),
        }
        session = h.create("claude", "queue", extra, approvals="ask")["result"]["session"]["id"]
        self.wait_listed(session, "r2")
        self.fill_the_pipe(
            session,
            probe,
            "r1",
            lambda text: {"decision": "deny", "message": text},
            lambda text: {
                "type": "control_response",
                "response": {
                    "subtype": "success",
                    "request_id": "ask-fill",
                    "response": {"behavior": "deny", "message": text},
                },
            },
        )
        self.answer_withdrawn_from_a_full_pipe(
            session, "r2", {"decision": "allow"}, withdraw, lambda: self.wait_listed(session, "r3")
        )
        resume.touch()

        allow = {"session": session, "request": "r3", "decision": "allow"}
        self.assertIn("result", h.rpc("session.answer", allow))
        self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "allowed")
        self.assertEqual(
            log.read_text().splitlines(),
            ["ask-fill", "ask-shared"],
            "the answer to r2 reached Claude as well as the answer to r3",
        )

    def test_a_permission_answer_withdrawn_while_the_acp_pipe_is_full_never_reaches_the_agent_after_its_turn(
        self,
    ) -> None:
        h = self.harness
        log, probe = h.root / "acp.log", h.root / "unread"
        withdraw, resume = h.root / "withdraw", h.root / "resume"
        extra = {
            "DLGT_FAKE_ACP_LOG": str(log),
            "DLGT_FAKE_QUEUE_WITHDRAW": str(withdraw),
            "DLGT_FAKE_QUEUE_RESUME": str(resume),
            "DLGT_FAKE_UNREAD": str(probe),
        }
        agent = {"command": [sys.executable, str(REPO / "tests/fixtures/fake-acp.py")]}
        session = h.create("fake-acp", "queue", extra, harness_spec=agent)["result"]["session"]["id"]
        self.wait_listed(session, "r2")
        self.fill_the_pipe(
            session,
            probe,
            "r1",
            lambda text: {"decision": "json", "json": {"name": text}},
            lambda text: {"jsonrpc": "2.0", "id": "form-queue", "result": {"action": "accept", "content": {"name": text}}},
        )
        # The agent ends the turn, which takes r2 with it, while it reads
        # nothing.
        self.answer_withdrawn_from_a_full_pipe(
            session, "r2", {"decision": "allow"}, withdraw, lambda: h.wait_state(session, "idle")
        )
        resume.touch()

        sent = h.rpc("session.send", {"session": session, "request_id": "after", "prompt": "after"})
        self.assertIn("result", sent, sent)
        deadline = time.monotonic() + 5
        while (settled := h.state(session))["execution_seq"] < 2 or settled["session"]["state"] != "idle":
            self.assertLess(time.monotonic(), deadline, settled)
            time.sleep(0.01)
        self.assertEqual(settled["result"]["final_text"], "said:after", settled)
        replies = [
            (entry["replied"], (entry.get("result") or {}).get("outcome"))
            for entry in map(json.loads, log.read_text().splitlines())
            if "replied" in entry
        ]
        self.assertNotIn(
            ("perm-queue", {"outcome": "selected", "optionId": "allow"}),
            replies,
            "the answer to r2 reached the agent after its turn ended",
        )

    def test_a_cancel_never_answers_a_permission_the_replaced_process_asked(self) -> None:
        self.harness.close()
        self.harness = Harness({"DLGT_TEST_PAUSE_BEFORE_ANSWER_DELIVERY_MS": "2000"})
        h = self.harness
        log = h.root / "acp.log"
        extra = {"DLGT_FAKE_ACP_LOG": str(log)}
        agent = {"command": [sys.executable, str(REPO / "tests/fixtures/fake-acp.py")]}
        session = h.create("fake-acp", "ask-first", extra, harness_spec=agent)["result"]["session"]["id"]
        h.wait_state(session, "blocked")
        stale = h.pending("session.answer", {"session": session, "request": "r1", "decision": "allow"})
        self.wait_answer_sending(session, "r1")
        restarted = h.rpc(
            "session.restart",
            {"session": session, "environment": h.provider_env(extra), "startup_timeout_ms": 2_000},
        )
        self.assertIn("result", restarted, restarted)
        # The replacement numbers its permissions afresh: r2 is its perm-1.
        sent = h.rpc("session.send", {"session": session, "request_id": "second", "prompt": "ask-second"})
        self.assertIn("result", sent, sent)
        blocked = h.wait_state(session, "blocked")
        self.assertEqual([listed["id"] for listed in blocked["requests"]], ["r2"], blocked)
        canceled = h.rpc("session.cancel", {"session": session, "timeout_ms": 3_000})
        self.assertIn("result", canceled, canceled)
        h.wait_state(session, "idle")
        answered = h.receive(stale)
        self.assertEqual(answered.get("error", {}).get("code"), "REQUEST_DELIVERY_FAILED", answered)

        entries = [json.loads(line) for line in log.read_text().splitlines()]
        askers = list(dict.fromkeys(entry["pid"] for entry in entries if "asked" in entry))
        self.assertEqual(len(askers), 2, entries)
        replacement = [
            (entry["replied"], entry["result"])
            for entry in entries
            if entry["pid"] == askers[1] and "replied" in entry
        ]
        self.assertEqual(replacement, [("perm-1", {"outcome": {"outcome": "cancelled"}})], entries)
        selected = [entry for entry in entries if "selected" in json.dumps(entry.get("result"))]
        self.assertEqual(selected, [], "the answer to r1 reached a process after its restart")

    def test_an_invalid_restart_leaves_a_pending_acp_permission_answerable(self) -> None:
        h = self.harness
        log = h.root / "acp.log"
        extra = {"DLGT_FAKE_ACP_LOG": str(log)}
        agent = {"command": [sys.executable, str(REPO / "tests/fixtures/fake-acp.py")]}
        session = h.create("fake-acp", "ask-first", extra, harness_spec=agent)["result"]["session"]["id"]
        h.wait_state(session, "blocked")
        refused = h.rpc("session.restart", {"session": session, "environment": {"BAD": 3}})
        self.assertEqual(refused.get("error", {}).get("code"), "INVALID_ARGUMENT", refused)
        state = h.state(session)
        self.assertEqual(
            (state["session"]["state"], [listed["id"] for listed in state["requests"]]),
            ("blocked", ["r1"]),
            state,
        )

        allow = {"session": session, "request": "r1", "decision": "allow"}
        self.assertEqual(h.rpc("session.answer", allow).get("result", {}).get("request", {}).get("id"), "r1")
        h.wait_state(session, "idle")
        replies = [
            (entry["replied"], entry["result"])
            for entry in map(json.loads, log.read_text().splitlines())
            if "replied" in entry
        ]
        self.assertEqual(replies, [("perm-1", {"outcome": {"outcome": "selected", "optionId": "allow"}})], replies)

    def test_an_acp_permission_sharing_a_prompts_request_id_stays_answerable(self) -> None:
        h = self.harness
        log = h.root / "acp.log"
        extra = {"DLGT_FAKE_ACP_LOG": str(log)}
        agent = {"command": [sys.executable, str(REPO / "tests/fixtures/fake-acp.py")]}
        session = h.create("fake-acp", "collide-id", extra, harness_spec=agent)["result"]["session"]["id"]
        blocked = h.wait_state(session, "blocked")
        self.assertEqual([listed["id"] for listed in blocked["requests"]], ["r1"], blocked)
        answered = h.rpc("session.answer", {"session": session, "request": "r1", "decision": "allow"})
        self.assertIn("result", answered, answered)
        h.wait_state(session, "idle")
        fetched = h.rpc("session.fetch", {"session": session})["result"]
        results = fetched["sessions"][0]["results"]
        self.assertEqual(len(results), 1, results)
        self.assertEqual(results[0]["status"], "completed", results)
        self.assertEqual(results[0]["final_text"], "said:collide-id", results)
        entries = [json.loads(line) for line in log.read_text().splitlines()]
        asked = [entry["asked"] for entry in entries if "asked" in entry]
        replied = [(entry["replied"], entry["result"]) for entry in entries if "replied" in entry]
        self.assertEqual(len(asked), 1, entries)
        self.assertIsInstance(asked[0], int, entries)
        self.assertEqual(replied, [(asked[0], {"outcome": {"outcome": "selected", "optionId": "allow"}})], entries)

    def test_cancel_returns_the_captured_execution_after_a_new_turn_starts(self) -> None:
        h = self.harness
        ready = h.root / "interrupt-result-ready"
        release = h.root / "interrupt-result-release"
        response = h.create(
            "claude",
            "hold-old",
            {
                "DLGT_FAKE_INTERRUPT_RESULT_FILE": str(ready),
                "DLGT_FAKE_INTERRUPT_RELEASE_FILE": str(release),
            },
            approvals="ask",
        )
        session = response["result"]["session"]["id"]
        h.wait_state(session, "busy")
        cancel = h.pending("session.cancel", {"session": session, "timeout_ms": 3_000})
        deadline = time.monotonic() + 3
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.002)
        self.assertTrue(ready.exists(), "fake Claude did not emit the canceled result")
        accepted = None
        for attempt in range(100):
            next_request = h.pending(
                "session.send",
                {"session": session, "request_id": f"next-{attempt}", "prompt": "after-next"},
                timeout=5,
            )
            deadline = time.monotonic() + 0.05
            while time.monotonic() < deadline:
                current = h.state(session)
                if current["session"]["state"] == "busy" and current["execution_seq"] == 2:
                    accepted = current
                    break
                try:
                    next_request.settimeout(0.001)
                    next_request.recv(1, socket.MSG_PEEK)
                    candidate = h.receive(next_request)
                    if "result" in candidate:
                        accepted = candidate
                    break
                except TimeoutError:
                    time.sleep(0.002)
            next_request.close()
            if accepted is not None:
                break
        self.assertIsNotNone(accepted, "the next execution was not accepted in the cancel poll window")
        release.touch()
        h.wait_state(session, "idle")
        canceled = h.receive(cancel)

        self.assertEqual(canceled.get("result", {}).get("result", {}).get("execution_seq"), 1, canceled)

    def test_a_steer_racing_claude_cancel_is_refused_or_canceled(self) -> None:
        self.harness.close()
        self.harness = Harness({"DLGT_TEST_PAUSE_AFTER_CANCEL_SNAPSHOT_MS": "400"})
        h = self.harness
        session = h.create("claude", "hold-queue", approvals="ask")["result"]["session"]["id"]
        h.wait_state(session, "busy")
        cancel = h.pending("session.cancel", {"session": session, "timeout_ms": 3_000})
        time.sleep(0.1)
        steer = h.rpc(
            "session.send",
            {"session": session, "request_id": "racing-steer", "prompt": "racing", "steer": True},
        )
        canceled = h.receive(cancel)
        self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
        if "result" in steer:
            history = h.rpc("session.fetch", {"session": session, "from_start": True, "messages": 64})
            racing = [
                message
                for bucket in history["result"]["sessions"]
                for message in bucket.get("messages", [])
                if message.get("kind") == "steer" and message.get("text") == "racing"
            ]
            self.assertTrue(racing and racing[-1].get("expired"), history)
        else:
            self.assertEqual(steer["error"]["code"], "NO_ACTIVE_EXECUTION", steer)

    def test_a_late_claude_cancel_never_releases_the_next_executions_cancel(self) -> None:
        self.harness.close()
        self.harness = Harness({"DLGT_TEST_PAUSE_AFTER_CANCEL_SNAPSHOT_MS": "1500"})
        h = self.harness
        session = h.create("claude", "ask-first", approvals="ask")["result"]["session"]["id"]
        h.wait_state(session, "blocked")
        late = h.pending("session.cancel", {"session": session, "timeout_ms": 5_000})
        time.sleep(0.2)
        # Execution 1 ends while its cancel sleeps on its snapshot, and the
        # cancel of execution 2 takes its own snapshot before the first wakes.
        h.rpc("session.answer", {"session": session, "request": "r1", "decision": "allow"})
        h.wait_state(session, "idle")
        h.rpc("session.send", {"session": session, "request_id": "second", "prompt": "hold-second"})
        h.wait_state(session, "busy")
        current = h.pending("session.cancel", {"session": session, "timeout_ms": 5_000})
        time.sleep(0.2)
        late = h.receive(late)
        # The second cancel is still asleep on its snapshot: a steer accepted
        # now would never be withdrawn.
        steer = h.rpc(
            "session.send",
            {"session": session, "request_id": "racing", "prompt": "queued-racing", "steer": True},
        )
        current = h.receive(current)

        self.assertEqual(late.get("result", {}).get("result", {}).get("execution_seq"), 1, late)
        self.assertEqual(steer.get("error", {}).get("code"), "NO_ACTIVE_EXECUTION", steer)
        self.assertEqual(current.get("result", {}).get("result", {}).get("execution_seq"), 2, current)
        self.assertEqual(current["result"]["result"]["status"], "canceled", current)
        h.wait_state(session, "idle")

    def test_a_claude_prompt_canceled_at_submission_never_runs(self) -> None:
        self.harness.close()
        self.harness = Harness({"DLGT_TEST_PAUSE_BEFORE_CLAUDE_RESERVATION_MS": "400"})
        h = self.harness
        session = h.create("claude", "first")["result"]["session"]["id"]
        h.wait_state(session, "idle", timeout=10)
        send = h.pending("session.send", {"session": session, "request_id": "second", "prompt": "second"})
        time.sleep(0.1)
        canceled = h.rpc("session.cancel", {"session": session, "timeout_ms": 3_000})
        h.receive(send)
        self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
        h.wait_state(session, "idle")
        h.rpc("session.send", {"session": session, "request_id": "third", "prompt": "third"})
        final = h.wait_state(session, "idle", timeout=10)["result"]
        self.assertEqual((final["execution_seq"], final["final_text"]), (3, "fake:third"), final)
        history = h.rpc("session.fetch", {"session": session, "from_start": True, "messages": 64})
        for bucket in history["result"]["sessions"]:
            for message in bucket.get("messages", []):
                if message.get("text") == "fake:second":
                    self.assertEqual(message.get("execution_seq"), 2, history)

    def test_a_duplicate_answer_during_delivery_replays_the_delivered_answer(self) -> None:
        self.harness.close()
        # The provider finishes while the receipt is held, so only dlgt's own
        # completion notification can wake the waiting duplicate.
        self.harness = Harness(
            {
                "DLGT_TEST_PAUSE_BEFORE_ANSWER_DELIVERY_MS": "400",
                "DLGT_TEST_PAUSE_BEFORE_ANSWER_RECEIPT_MS": "1000",
            }
        )
        h = self.harness
        session = h.create("claude", "ask", approvals="ask")["result"]["session"]["id"]
        h.wait_state(session, "blocked")
        answer = {"session": session, "request": "r1", "decision": "allow"}
        first = h.pending("session.answer", answer)
        time.sleep(0.1)
        duplicate_started = time.monotonic()
        duplicate = h.rpc("session.answer", answer)
        self.assertLess(time.monotonic() - duplicate_started, 4, "duplicate missed the delivery notification")
        first = h.receive(first)
        self.assertIn("result", first, first)
        self.assertTrue(duplicate.get("result", {}).get("replayed"), duplicate)
        self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "allowed")

    def test_a_late_denial_receipt_counts_against_its_own_execution(self) -> None:
        self.harness.close()
        self.harness = Harness({"DLGT_TEST_PAUSE_BEFORE_ANSWER_RECEIPT_MS": "600"})
        h = self.harness
        session = h.create("claude", "ask", approvals="ask")["result"]["session"]["id"]
        h.wait_state(session, "blocked")
        answer = h.pending("session.answer", {"session": session, "request": "r1", "decision": "deny"})
        h.wait_state(session, "idle")
        h.rpc("session.send", {"session": session, "request_id": "next", "prompt": "hold-next"})
        h.wait_state(session, "busy")
        self.assertIn("result", h.receive(answer))
        history = h.rpc("session.fetch", {"session": session, "from_start": True, "messages": 64})
        approvals = [
            message
            for bucket in history["result"]["sessions"]
            for message in bucket.get("messages", [])
            if message.get("kind") == "approval"
        ]
        self.assertEqual([message.get("execution_seq") for message in approvals], [1], history)
        first = [
            result
            for bucket in history["result"]["sessions"]
            for result in bucket.get("results", [])
            if result.get("execution_seq") == 1
        ]
        self.assertEqual([result.get("denied_requests") for result in first], [1], history)
        h.rpc("session.cancel", {"session": session, "timeout_ms": 3_000})
        latest = h.wait_state(session, "idle")["result"]
        self.assertEqual((latest["execution_seq"], latest["denied_requests"]), (2, 0), latest)

    def test_cancel_settles_when_the_provider_exits_mid_cancel(self) -> None:
        h = self.harness
        pid_file = h.root / "claude.pid"
        session = h.create(
            "claude",
            "hold-exit",
            {"DLGT_FAKE_INTERRUPT_DELAY": "20", "DLGT_FAKE_PID_FILE": str(pid_file)},
        )["result"]["session"]["id"]
        h.wait_state(session, "busy")
        cancel = h.pending("session.cancel", {"session": session, "timeout_ms": 5_000})
        time.sleep(0.3)
        os.killpg(os.getpgid(int(pid_file.read_text())), signal.SIGKILL)
        started = time.monotonic()
        canceled = h.receive(cancel)
        self.assertLess(time.monotonic() - started, 4, canceled)
        self.assertIn("result", canceled, canceled)
        self.assertEqual(canceled["result"]["session"]["state"], "failed", canceled)

    def test_multiple_queued_claude_steers_are_canceled_before_followup(self) -> None:
        h = self.harness
        response = h.create("claude", "hold-queue", approvals="ask")
        session = response["result"]["session"]["id"]
        h.wait_state(session, "busy")
        for request_id, text in [("queued-one", "queued-first"), ("queued-two", "queued-second")]:
            accepted = h.rpc(
                "session.send",
                {"session": session, "request_id": request_id, "prompt": text, "steer": True},
            )
            self.assertIn("result", accepted, accepted)
        canceled = h.rpc("session.cancel", {"session": session, "timeout_ms": 3_000})
        self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
        history = h.rpc("session.fetch", {"session": session, "from_start": True, "messages": 64})
        steer_messages = [
            message
            for bucket in history.get("result", {}).get("sessions", [])
            for message in bucket.get("messages", [])
            if message.get("kind") == "steer"
        ]
        expired = [message for message in steer_messages if message.get("expired")]
        self.assertEqual(len(expired), 2, history)
        self.assertEqual({message["text"] for message in expired}, {"queued-first", "queued-second"})

        h.rpc("session.send", {"session": session, "request_id": "after-queues", "prompt": "after-queues"})
        final = h.wait_state(session, "idle")["result"]
        self.assertEqual(final["execution_seq"], 2, final)
        self.assertEqual(final["final_text"], "fake:after-queues", final)

    def test_oversized_session_metadata_is_rejected_at_the_rpc_boundary(self) -> None:
        h = self.harness
        created = h.create("claude", "big title", title="t" * 300_000)
        self.assertEqual(created.get("error", {}).get("code"), "INVALID_ARGUMENT", str(created)[:300])
        resumed = h.rpc(
            "session.send",
            {
                "session": "claude:" + "a" * 280_000,
                "resume": True,
                "request_id": "huge-resume",
                "prompt": "hello",
                "cwd": str(h.root),
                "environment": h.provider_env(),
            },
        )
        self.assertEqual(resumed.get("error", {}).get("code"), "INVALID_ARGUMENT", str(resumed)[:300])

    def test_native_config_errors_are_invalid_arguments_at_their_own_location(self) -> None:
        h = self.harness
        claude_state = h.home / ".claude.json"
        claude_state.write_text('{\n  "nested": {"projects": {}},\n  "projects": 3\n}\n')
        response = h.create("claude", "bad claude projects")
        self.assertEqual(response.get("error", {}).get("code"), "INVALID_ARGUMENT", response)
        self.assertIn(f"{claude_state}:3:", response["error"]["message"])
        claude_state.write_text("{not json")
        response = h.create("claude", "bad claude json")
        self.assertEqual(response.get("error", {}).get("code"), "INVALID_ARGUMENT", response)
        claude_state.unlink()

        codex_home = h.home / ".codex"
        codex_home.mkdir()
        config = codex_home / "config.toml"
        config.write_text('model = "m"\n\n# note\n\nprojects = 3\n')
        response = h.create("codex", "bad codex projects")
        self.assertEqual(response.get("error", {}).get("code"), "INVALID_ARGUMENT", response)
        self.assertIn(f"{config}:5:", response["error"]["message"])

    def test_a_codex_transport_lost_during_turn_start_is_session_unavailable(self) -> None:
        h = self.harness
        pid_file = h.root / "codex.pid"
        session = h.create("codex", "first", {"DLGT_FAKE_CODEX_PID_FILE": str(pid_file)})["result"]["session"]["id"]
        h.wait_state(session, "idle")
        provider = int(pid_file.read_text())
        os.kill(provider, signal.SIGSTOP)
        send = h.pending("session.send", {"session": session, "request_id": "lost", "prompt": "second"})
        time.sleep(0.3)
        os.killpg(os.getpgid(provider), signal.SIGKILL)
        response = h.receive(send)
        self.assertEqual(response.get("error", {}).get("code"), "SESSION_UNAVAILABLE", response)

    def test_unavailable_codex_discovery_is_a_launch_failure(self) -> None:
        self.harness.close()
        self.harness = Harness({"DLGT_CODEX_BIN": "/nonexistent/codex"})
        response = self.harness.rpc("model.list", {"harness": "codex"})
        self.assertEqual(response.get("error", {}).get("code"), "LAUNCH_FAILED", response)

    def test_stdio_profile_list_keeps_a_config_error_code(self) -> None:
        h = self.harness
        config = h.root / "bad-config.toml"
        config.write_text("[profiles\n")
        proxy = subprocess.run(
            [str(BIN), "rpc", "--stdio"],
            input=json.dumps({"id": "p", "method": "profile.list", "params": {}}) + "\n",
            env=dict(h.environment, DLGT_CONFIG=str(config)),
            capture_output=True,
            text=True,
            timeout=20,
        )
        line = next(line for line in proxy.stdout.splitlines() if line.strip())
        self.assertEqual(json.loads(line).get("error", {}).get("code"), "INVALID_ARGUMENT", proxy.stdout)

    def test_codex_cancel_settles_when_the_terminal_event_precedes_the_interrupt_reply(self) -> None:
        h = self.harness
        session = h.create("codex", "hold-order", {"DLGT_FAKE_INTERRUPT_REPLY_LAST": "1"})["result"]["session"]["id"]
        h.wait_state(session, "busy")
        canceled = h.rpc("session.cancel", {"session": session, "timeout_ms": 3_000})
        self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
        h.wait_state(session, "idle")
        followup = h.rpc("session.send", {"session": session, "request_id": "after-order", "prompt": "next"})
        self.assertIn("result", followup, followup)

    def test_another_turns_completion_before_the_start_response_never_ends_the_execution(self) -> None:
        h = self.harness
        extra = {"DLGT_FAKE_FOREIGN_COMPLETION_AT_TURN": "2"}
        session = h.create("codex", "first", extra)["result"]["session"]["id"]
        h.wait_state(session, "idle")
        sent = h.rpc("session.send", {"session": session, "request_id": "foreign", "prompt": "second"})
        self.assertIn("result", sent, sent)
        latest = h.wait_state(session, "idle")
        self.assertEqual(
            (latest["execution_seq"], latest["result"]["status"], latest["result"]["final_text"]),
            (2, "completed", "fake:second"),
            latest,
        )
        history = self.history_of(session)
        results = [
            (result.get("execution_seq"), result.get("status"))
            for bucket in history["sessions"]
            for result in bucket.get("results", [])
        ]
        self.assertEqual(results, [(1, "completed"), (2, "completed")], history)
        self.assertNotIn("WRONG-RESULT", json.dumps(history))

    def test_a_turn_reported_before_its_start_response_settles_once_the_response_binds_it(self) -> None:
        h = self.harness
        extra = {"DLGT_FAKE_NOTIFY_BEFORE_ACK_AT_TURN": "2"}
        session = h.create("codex", "first", extra)["result"]["session"]["id"]
        h.wait_state(session, "idle")
        sent = h.rpc("session.send", {"session": session, "request_id": "early", "prompt": "second"})
        self.assertIn("result", sent, sent)
        latest = h.wait_state(session, "idle")
        self.assertEqual(
            (latest["execution_seq"], latest["result"]["status"], latest["result"]["final_text"]),
            (2, "completed", "fake:second"),
            latest,
        )
        said = [
            (message.get("execution_seq"), message.get("text"))
            for bucket in self.history_of(session)["sessions"]
            for message in bucket.get("messages", [])
            if message.get("kind") == "assistant"
        ]
        self.assertEqual(said, [(1, "fake:first"), (2, "fake:second")])

    def test_another_turn_reported_before_the_start_response_never_becomes_an_execution(self) -> None:
        h = self.harness
        extra = {
            "DLGT_FAKE_NOTIFY_BEFORE_ACK_AT_TURN": "2",
            "DLGT_FAKE_FOREIGN_TURN_BEFORE_ACK_AT_TURN": "2",
        }
        session = h.create("codex", "first", extra)["result"]["session"]["id"]
        h.wait_state(session, "idle")
        sent = h.rpc("session.send", {"session": session, "request_id": "foreign-turn", "prompt": "second"})
        self.assertIn("result", sent, sent)
        latest = h.wait_state(session, "idle")
        self.assertEqual(
            (latest["execution_seq"], latest["result"]["status"], latest["result"]["final_text"]),
            (2, "completed", "fake:second"),
            latest,
        )
        history = self.history_of(session)
        results = [
            (result.get("execution_seq"), result.get("status"))
            for bucket in history["sessions"]
            for result in bucket.get("results", [])
        ]
        self.assertEqual(results, [(1, "completed"), (2, "completed")], history)
        self.assertNotIn("WRONG", json.dumps(history))

    def test_an_error_of_another_turn_never_reaches_the_running_execution(self) -> None:
        h = self.harness
        session = h.create("codex", "first", {"DLGT_FAKE_FOREIGN_ERROR_AT_TURN": "1"})["result"]["session"]["id"]
        latest = h.wait_state(session, "idle")
        self.assertEqual((latest["execution_seq"], latest["result"]["final_text"]), (1, "fake:first"), latest)
        self.assertNotIn("FOREIGN", json.dumps(self.history_of(session)))
        self.assertNotIn("provider.retrying", self.events_of(session))

    def test_a_cancel_never_interrupts_a_turn_codex_ended_before_its_start_response(self) -> None:
        h = self.harness
        log = h.root / "codex.log"
        reported = h.root / "turn-reported"
        release = h.root / "ack-release"
        extra = {
            "DLGT_FAKE_NOTIFY_BEFORE_ACK_AT_TURN": "2",
            "DLGT_FAKE_HOLD_ACK_AFTER_REPORT": str(release),
            "DLGT_FAKE_TURN_START_SEEN": str(reported),
            "DLGT_FAKE_REJECT_FINISHED_INTERRUPT": "1",
            "DLGT_FAKE_CODEX_LOG": str(log),
        }
        session = h.create("codex", "first", extra)["result"]["session"]["id"]
        h.wait_state(session, "idle")
        sent = h.rpc("session.send", {"session": session, "request_id": "early", "prompt": "second"})
        self.assertIn("result", sent, sent)
        deadline = time.monotonic() + 5
        while not reported.exists() and time.monotonic() < deadline:
            time.sleep(0.005)
        self.assertTrue(reported.exists(), "fake Codex did not report the turn before its start response")
        # The turn's start and completion reach dlgt before the cancel does.
        time.sleep(0.2)
        cancel = h.pending("session.cancel", {"session": session, "timeout_ms": 5_000})
        time.sleep(0.3)
        release.touch()
        canceled = h.receive(cancel)
        self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
        h.wait_state(session, "idle")
        self.assertNotIn('"method":"turn/interrupt"', log.read_text())
        followup = h.rpc("session.send", {"session": session, "request_id": "after-early", "prompt": "third"})
        self.assertIn("result", followup, followup)
        self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "fake:third")

    def test_a_turn_codex_starts_right_after_a_canceled_turn_ended_is_its_own_execution(self) -> None:
        h = self.harness
        log = h.root / "codex.log"
        reported = h.root / "turn-reported"
        release = h.root / "ack-release"
        extra = {
            "DLGT_FAKE_NOTIFY_BEFORE_ACK_AT_TURN": "2",
            "DLGT_FAKE_HOLD_ACK_AFTER_REPORT": str(release),
            "DLGT_FAKE_TURN_START_SEEN": str(reported),
            "DLGT_FAKE_START_AFTER_ACK": "1",
            "DLGT_FAKE_CODEX_LOG": str(log),
        }
        session = h.create("codex", "first", extra)["result"]["session"]["id"]
        h.wait_state(session, "idle")
        sent = h.rpc("session.send", {"session": session, "request_id": "early", "prompt": "second"})
        self.assertIn("result", sent, sent)
        deadline = time.monotonic() + 5
        while not reported.exists() and time.monotonic() < deadline:
            time.sleep(0.005)
        self.assertTrue(reported.exists(), "fake Codex did not report the turn before its start response")
        # The turn's start and completion reach dlgt before the cancel does,
        # and Codex starts its next turn as soon as it acknowledges this one.
        time.sleep(0.2)
        cancel = h.pending("session.cancel", {"session": session, "timeout_ms": 5_000})
        h.wait_state(session, "canceling")
        release.touch()
        canceled = h.receive(cancel)
        self.assertEqual(
            (canceled.get("result", {}).get("result", {}).get("execution_seq"),
             canceled.get("result", {}).get("result", {}).get("status")),
            (2, "canceled"),
            canceled,
        )
        self.assertEqual(h.wait_state(session, "busy")["execution_seq"], 3)
        canceled = h.rpc("session.cancel", {"session": session, "timeout_ms": 3_000})
        self.assertEqual(
            (canceled.get("result", {}).get("result", {}).get("execution_seq"),
             canceled.get("result", {}).get("result", {}).get("status")),
            (3, "canceled"),
            canceled,
        )
        interrupts = [line for line in log.read_text().splitlines() if '"method":"turn/interrupt"' in line]
        self.assertEqual(len(interrupts), 1, interrupts)
        self.assertIn('"turnId":"turn-3"', interrupts[0])
        h.wait_state(session, "idle")

    def report_turn_before_its_response(self, h: Harness, extra: dict, cancel: bool) -> tuple[str, dict]:
        """Send turn 2 to a fake Codex that reports the whole turn before it
        answers turn/start, and answers only once dlgt has read the report;
        with `cancel`, the turn is canceled before the answer. Returns the
        Session and the cancel's reply."""
        reported = h.root / "turn-reported"
        release = h.root / "ack-release"
        extra = {
            "DLGT_FAKE_NOTIFY_BEFORE_ACK_AT_TURN": "2",
            "DLGT_FAKE_HOLD_ACK_AFTER_REPORT": str(release),
            "DLGT_FAKE_TURN_START_SEEN": str(reported),
            **extra,
        }
        session = h.create("codex", "first", extra)["result"]["session"]["id"]
        h.wait_state(session, "idle")
        sent = h.rpc("session.send", {"session": session, "request_id": "early", "prompt": "second"})
        self.assertIn("result", sent, sent)
        deadline = time.monotonic() + 10
        while not reported.exists() and time.monotonic() < deadline:
            time.sleep(0.005)
        self.assertTrue(reported.exists(), "fake Codex did not report the turn before its start response")
        time.sleep(0.3)
        canceled = {}
        if cancel:
            pending = h.pending("session.cancel", {"session": session, "timeout_ms": 5_000})
            h.wait_state(session, "canceling")
            release.touch()
            canceled = h.receive(pending)
        else:
            release.touch()
        return session, canceled

    def test_a_turn_end_too_large_to_hold_before_its_start_response_settles_from_the_thread(self) -> None:
        h = self.harness
        extra = {
            "DLGT_FAKE_LARGE_END_BEFORE_ACK": str(4 * 1024 * 1024),
            "DLGT_FAKE_THREAD_READ_ENDED_AFTER": "0",
        }
        session, _ = self.report_turn_before_its_response(h, extra, cancel=False)
        latest = h.wait_state(session, "idle")
        self.assertEqual(
            (latest["execution_seq"], latest["result"]["status"], latest["result"]["final_text"]),
            (2, "completed", "recovered:turn-2"),
            latest,
        )
        followup = h.rpc("session.send", {"session": session, "request_id": "after-large", "prompt": "third"})
        self.assertIn("result", followup, followup)
        self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "fake:third")

    def test_a_cancel_never_fails_a_turn_whose_end_was_too_large_to_hold(self) -> None:
        h = self.harness
        log = h.root / "codex.log"
        # The thread's first read still shows the turn running, so the cancel
        # interrupts the ended turn and Codex refuses.
        extra = {
            "DLGT_FAKE_LARGE_END_BEFORE_ACK": str(4 * 1024 * 1024),
            "DLGT_FAKE_THREAD_READ_ENDED_AFTER": "1",
            "DLGT_FAKE_REJECT_FINISHED_INTERRUPT": "1",
            "DLGT_FAKE_CODEX_LOG": str(log),
        }
        session, canceled = self.report_turn_before_its_response(h, extra, cancel=True)
        self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
        latest = h.wait_state(session, "idle")
        self.assertEqual((latest["execution_seq"], latest["result"]["status"]), (2, "canceled"), latest)
        self.assertEqual(log.read_text().count('"method":"turn/interrupt"'), 1)
        followup = h.rpc("session.send", {"session": session, "request_id": "after-refused", "prompt": "third"})
        self.assertIn("result", followup, followup)
        self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "fake:third")

    def test_a_cancel_settles_a_turn_the_thread_shows_completed_while_codex_runs_the_next(self) -> None:
        h = self.harness
        pid_file = h.root / "codex.pid"
        # Codex starts its next turn as soon as it acknowledges this one, so
        # every read shows the thread active, this turn completed, and the
        # next one in progress.
        extra = {
            "DLGT_FAKE_LARGE_END_BEFORE_ACK": str(4 * 1024 * 1024),
            "DLGT_FAKE_START_AFTER_ACK": "1",
            "DLGT_FAKE_THREAD_READ_ENDED_AFTER": "0",
            "DLGT_FAKE_REJECT_FINISHED_INTERRUPT": "1",
            "DLGT_FAKE_CODEX_PID_FILE": str(pid_file),
        }
        session, canceled = self.report_turn_before_its_response(h, extra, cancel=True)
        self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
        latest = h.wait_state(session, "idle")
        self.assertEqual((latest["execution_seq"], latest["result"]["status"]), (2, "canceled"), latest)
        # The process running the next turn was never stopped.
        os.kill(int(pid_file.read_text().strip()), 0)
        followup = h.rpc("session.send", {"session": session, "request_id": "after-active", "prompt": "third"})
        self.assertIn("result", followup, followup)
        self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "fake:third")

    def test_a_turn_codex_starts_right_after_the_read_that_ends_a_canceled_turn_is_its_own_execution(self) -> None:
        h = self.harness
        log = h.root / "codex.log"
        # The first read still shows the ended turn running, so the cancel
        # interrupts it and Codex refuses. The next read shows it completed,
        # and Codex starts its next turn right after that response.
        extra = {
            "DLGT_FAKE_LARGE_END_BEFORE_ACK": str(4 * 1024 * 1024),
            "DLGT_FAKE_THREAD_READ_ENDED_AFTER": "1",
            "DLGT_FAKE_START_AFTER_ENDED_READ": "1",
            "DLGT_FAKE_REJECT_FINISHED_INTERRUPT": "1",
            "DLGT_FAKE_CODEX_LOG": str(log),
        }
        session, canceled = self.report_turn_before_its_response(h, extra, cancel=True)
        self.assertEqual(
            (canceled.get("result", {}).get("result", {}).get("execution_seq"),
             canceled.get("result", {}).get("result", {}).get("status")),
            (2, "canceled"),
            canceled,
        )
        self.assertEqual(h.wait_state(session, "busy")["execution_seq"], 3)
        canceled = h.rpc("session.cancel", {"session": session, "timeout_ms": 3_000})
        self.assertEqual(
            (canceled.get("result", {}).get("result", {}).get("execution_seq"),
             canceled.get("result", {}).get("result", {}).get("status")),
            (3, "canceled"),
            canceled,
        )
        interrupted = [
            json.loads(line)["params"]["turnId"]
            for line in log.read_text().splitlines()
            if '"method":"turn/interrupt"' in line
        ]
        self.assertEqual(interrupted, ["turn-2", "turn-3"])
        h.wait_state(session, "idle")

    def cancel_refused_for_a_turn_the_thread_shows(self, h: Harness, statuses: str) -> tuple[str, dict]:
        """Cancel turn 2, whose end was too large to hold, while the thread's
        record still shows nothing of it, so the cancel interrupts the ended
        turn and Codex refuses; each read after the refusal shows the turn
        with the next of `statuses`. Returns the Session and the cancel's
        reply."""
        extra = {
            "DLGT_FAKE_LARGE_END_BEFORE_ACK": str(4 * 1024 * 1024),
            "DLGT_FAKE_REJECT_FINISHED_INTERRUPT": "1",
            "DLGT_FAKE_THREAD_READ_AFTER_REFUSAL": statuses,
        }
        return self.report_turn_before_its_response(h, extra, cancel=True)

    def test_a_refused_interrupt_never_settles_a_turn_one_read_shows_failed_or_interrupted(self) -> None:
        for status in ("failed", "interrupted"):
            with self.subTest(status=status):
                h = Harness()
                try:
                    # The next read shows the turn running: Codex refused to
                    # interrupt a turn it still runs, which fails the Session.
                    session, _ = self.cancel_refused_for_a_turn_the_thread_shows(h, f"{status},inProgress")
                    h.wait_state(session, "failed")
                finally:
                    h.close()

    def test_a_refused_interrupt_settles_a_turn_two_reads_in_a_row_show_failed_or_interrupted(self) -> None:
        for status in ("failed", "interrupted"):
            with self.subTest(status=status):
                h = Harness()
                try:
                    session, canceled = self.cancel_refused_for_a_turn_the_thread_shows(h, status)
                    self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
                    self.assertEqual(h.wait_state(session, "idle")["execution_seq"], 2)
                    followup = h.rpc("session.send", {"session": session, "request_id": "after", "prompt": "third"})
                    self.assertIn("result", followup, followup)
                    self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "fake:third")
                finally:
                    h.close()

    def test_a_turn_end_held_before_its_start_response_outlasts_the_ends_of_other_turns(self) -> None:
        for ends in ("1024x1", f"5x{900 * 1024}"):
            with self.subTest(ends=ends):
                h = Harness()
                try:
                    extra = {"DLGT_FAKE_FOREIGN_ENDS_BEFORE_ACK": ends}
                    session, _ = self.report_turn_before_its_response(h, extra, cancel=False)
                    latest = h.wait_state(session, "idle")
                    self.assertEqual(
                        (latest["execution_seq"], latest["result"]["status"], latest["result"]["final_text"]),
                        (2, "completed", "fake:second"),
                        latest,
                    )
                finally:
                    h.close()

    def test_a_cancel_settles_a_turn_whose_end_outlasted_the_ends_of_other_turns(self) -> None:
        h = self.harness
        log = h.root / "codex.log"
        extra = {
            "DLGT_FAKE_FOREIGN_ENDS_BEFORE_ACK": "1024x1",
            "DLGT_FAKE_REJECT_FINISHED_INTERRUPT": "1",
            "DLGT_FAKE_CODEX_LOG": str(log),
        }
        session, canceled = self.report_turn_before_its_response(h, extra, cancel=True)
        self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
        latest = h.wait_state(session, "idle")
        self.assertEqual((latest["execution_seq"], latest["result"]["status"]), (2, "canceled"), latest)
        self.assertNotIn('"method":"turn/interrupt"', log.read_text())

    def test_a_turn_codex_ends_while_its_interrupt_is_on_the_way_settles_the_cancel(self) -> None:
        h = self.harness
        log = h.root / "codex.log"
        extra = {
            "DLGT_FAKE_FINISH_BEFORE_INTERRUPT": "1",
            "DLGT_FAKE_REJECT_FINISHED_INTERRUPT": "1",
            "DLGT_FAKE_CODEX_LOG": str(log),
        }
        session = h.create("codex", "hold-race", extra)["result"]["session"]["id"]
        h.wait_state(session, "busy")
        canceled = h.rpc("session.cancel", {"session": session, "timeout_ms": 3_000})
        self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
        h.wait_state(session, "idle")
        self.assertEqual(log.read_text().count('"method":"turn/interrupt"'), 1)
        followup = h.rpc("session.send", {"session": session, "request_id": "after-race", "prompt": "next"})
        self.assertIn("result", followup, followup)
        self.assertEqual(h.wait_state(session, "idle")["result"]["final_text"], "fake:next")

    def test_a_turn_codex_starts_on_its_own_can_be_canceled(self) -> None:
        h = self.harness
        log = h.root / "codex.log"
        session = h.create("codex", "unsolicited", {"DLGT_FAKE_CODEX_LOG": str(log)})["result"]["session"]["id"]
        deadline = time.monotonic() + 5
        latest = {}
        while time.monotonic() < deadline:
            latest = h.state(session)
            if (latest["session"]["state"], latest["execution_seq"]) == ("busy", 2):
                break
            time.sleep(0.01)
        self.assertEqual((latest["session"]["state"], latest["execution_seq"]), ("busy", 2), latest)
        canceled = h.rpc("session.cancel", {"session": session, "timeout_ms": 3_000})
        self.assertEqual(
            (canceled.get("result", {}).get("result", {}).get("execution_seq"),
             canceled.get("result", {}).get("result", {}).get("status")),
            (2, "canceled"),
            canceled,
        )
        interrupts = [line for line in log.read_text().splitlines() if '"method":"turn/interrupt"' in line]
        self.assertEqual(len(interrupts), 1, interrupts)
        self.assertIn('"turnId":"turn-2"', interrupts[0])
        h.wait_state(session, "idle")

    def test_a_send_racing_restart_never_strands_the_replacement(self) -> None:
        for harness in ("claude", "codex"):
            self.harness.close()
            self.harness = Harness({"DLGT_TEST_PAUSE_BEFORE_SUBMIT_RESERVATION_MS": "800"})
            h = self.harness
            session = h.create(harness, "hello")["result"]["session"]["id"]
            h.wait_state(session, "idle", timeout=10)
            send = h.pending("session.send", {"session": session, "request_id": "racy", "prompt": "racy"})
            time.sleep(0.2)
            restarted = h.rpc(
                "session.restart",
                {"session": session, "environment": h.provider_env(), "startup_timeout_ms": 5_000},
            )
            self.assertIn("result", restarted, restarted)
            raced = h.receive(send)
            self.assertEqual(raced.get("error", {}).get("code"), "SESSION_UNAVAILABLE", (harness, raced))
            h.wait_state(session, "idle")
            followup = h.rpc("session.send", {"session": session, "request_id": "later", "prompt": "later"})
            self.assertIn("result", followup, (harness, followup))

    def test_a_session_on_an_older_version_daemon_can_be_inspected_and_stopped(self) -> None:
        h = self.harness
        old_socket = h.root / "dlgt/run/0.0.1/dlgt.sock"
        old_socket.parent.mkdir(parents=True)
        old_log = (h.root / "old-daemon.log").open("w")
        old_daemon = subprocess.Popen(
            [str(BIN), "server", "--foreground"],
            env=dict(h.daemon_env, DLGT_SOCKET=str(old_socket)),
            stdout=old_log,
            stderr=old_log,
        )
        try:
            deadline = time.monotonic() + 5
            while not h.accepts(old_socket):
                self.assertLess(time.monotonic(), deadline, "old daemon did not listen")
                time.sleep(0.01)

            def cli(*args: str) -> dict:
                done = subprocess.run(
                    [str(BIN), *args], env=h.environment, capture_output=True, text=True, timeout=30
                )
                return json.loads(done.stdout)

            create = {
                "title": "old",
                "harness": "claude",
                "cwd": str(h.root),
                "environment": h.provider_env(),
                "request_id": "old-create",
                "prompt": "first",
            }
            with socket.socket(socket.AF_UNIX) as connection:
                connection.connect(str(old_socket))
                connection.sendall((json.dumps({"id": "old", "method": "session.create", "params": create}) + "\n").encode())
                session = json.loads(connection.makefile().readline())["result"]["session"]["id"]
            cli("fetch", session, "--wait", "10s")

            sent = cli("send", session, "--request-id", "old-hold", "--", "hold")
            self.assertTrue(sent.get("ok"), sent)
            shown = cli("show", session)
            self.assertEqual(shown.get("session", {}).get("state"), "busy", shown)
            canceled = cli("cancel", session)
            self.assertTrue(canceled.get("ok"), canceled)
            restarted = cli("restart", session)
            self.assertTrue(restarted.get("ok"), restarted)
            stopped = cli("stop", session, "--force")
            self.assertTrue(stopped.get("ok"), stopped)
        finally:
            old_daemon.kill()
            old_daemon.wait(timeout=3)
            old_log.close()

    def test_the_replaced_codex_connection_closing_never_fails_the_restart(self) -> None:
        h = self.harness
        session = h.create("codex", "hello")["result"]["session"]["id"]
        h.wait_state(session, "idle")
        for attempt in range(5):
            restarted = h.rpc(
                "session.restart",
                {"session": session, "environment": h.provider_env(), "startup_timeout_ms": 5_000},
            )
            self.assertIn("result", restarted, (attempt, restarted))
            # The old app-server's transport closes after the replacement is up.
            time.sleep(0.5)
            self.assertEqual(h.state(session)["session"]["state"], "idle", attempt)
            sent = h.rpc(
                "session.send",
                {"session": session, "request_id": f"after-restart-{attempt}", "prompt": "again"},
            )
            self.assertIn("result", sent, (attempt, sent))
            h.wait_state(session, "idle")

    def test_a_stale_restart_cannot_strand_a_completed_restart(self) -> None:
        h = self.harness
        session = h.create("claude", "hello")["result"]["session"]["id"]
        h.wait_state(session, "idle")
        stale = h.pending(
            "session.restart",
            {
                "session": session,
                "environment": h.provider_env({"DLGT_TEST_PAUSE_BEFORE_RESTART_CLAIM_MS": "1500"}),
                "startup_timeout_ms": 10_000,
            },
            timeout=20,
        )
        time.sleep(0.2)
        completed = h.rpc(
            "session.restart",
            {"session": session, "environment": h.provider_env(), "startup_timeout_ms": 5_000},
        )
        self.assertIn("result", completed, completed)
        stale_response = h.receive(stale)
        self.assertEqual(stale_response.get("error", {}).get("code"), "SESSION_UNAVAILABLE", stale_response)
        h.wait_state(session, "idle")
        followup = h.rpc("session.send", {"session": session, "request_id": "after-restarts", "prompt": "after"})
        self.assertIn("result", followup, followup)

    def test_a_restart_that_saw_the_id_before_a_rotation_never_resumes_it(self) -> None:
        h = self.harness
        session = h.create("claude", "hello")["result"]["session"]["id"]
        h.wait_state(session, "idle")
        # The replacement reports a new Claude session ID on its next prompt.
        rotating = h.rpc(
            "session.restart",
            {
                "session": session,
                "environment": h.provider_env({"DLGT_FAKE_ROTATE_AT_START": "1"}),
                "startup_timeout_ms": 5_000,
            },
        )
        self.assertIn("result", rotating, rotating)
        stale = h.pending(
            "session.restart",
            {
                "session": session,
                "environment": h.provider_env({"DLGT_TEST_PAUSE_BEFORE_RESTART_CLAIM_MS": "1500"}),
                "startup_timeout_ms": 10_000,
            },
            timeout=20,
        )
        time.sleep(0.2)
        h.rpc("session.send", {"session": session, "request_id": "rotate", "prompt": "rotate"})
        rotated = f"{session}-rotated"
        deadline = time.monotonic() + 5
        current = h.state(session)["session"]
        while (current["id"], current["state"]) != (rotated, "idle") and time.monotonic() < deadline:
            time.sleep(0.01)
            current = h.state(session)["session"]
        self.assertEqual((current["id"], current["state"]), (rotated, "idle"), current)
        stale_response = h.receive(stale)
        self.assertEqual(stale_response.get("error", {}).get("code"), "SESSION_UNAVAILABLE", stale_response)
        current = h.state(session)["session"]
        self.assertEqual((current["id"], current["state"]), (rotated, "idle"), current)

    def test_a_provider_exit_is_seen_while_a_descendant_holds_its_output(self) -> None:
        h = self.harness
        for harness in ("claude", "codex"):
            holder_file = h.root / f"{harness}-holder.pid"
            session = h.create(harness, "first", {"DLGT_FAKE_HOLDER_PID_FILE": str(holder_file)})["result"]["session"]["id"]
            h.wait_state(session, "idle")
            h.rpc("session.send", {"session": session, "request_id": f"{harness}-crash", "prompt": "crash-hold"})
            h.wait_state(session, "failed", timeout=5)
            deadline = time.monotonic() + 3
            while not (holder_file.exists() and holder_file.read_text().strip()) and time.monotonic() < deadline:
                time.sleep(0.01)
            time.sleep(0.2)
            holder = int(holder_file.read_text())
            state = subprocess.run(
                ["ps", "-o", "stat=", "-p", str(holder)], check=False, capture_output=True, text=True
            ).stdout.strip()
            self.assertTrue(not state or state.startswith("Z"), f"{harness} descendant survived: {state}")

    def test_workspace_trust_is_written_where_the_launch_environment_points(self) -> None:
        h = self.harness
        selected = h.root / "selected-home"
        selected.mkdir()
        response = h.create("claude", "trust", {"HOME": str(selected)})
        self.assertIn("result", response, response)
        self.assertTrue((selected / ".claude.json").exists())
        self.assertFalse((h.home / ".claude.json").exists())
        codex_home = h.root / "selected-codex"
        response = h.create("codex", "trust", {"CODEX_HOME": str(codex_home)})
        self.assertIn("result", response, response)
        self.assertTrue((codex_home / "config.toml").exists())
        self.assertFalse((h.home / ".codex" / "config.toml").exists())
        response = h.create("codex", "trust", {"CODEX_HOME": "relative-codex"})
        self.assertIn("result", response, response)
        self.assertTrue((h.root / "relative-codex" / "config.toml").exists())

    def test_answer_receipts_keep_their_fields_when_retention_trims_the_request(self) -> None:
        self.harness.close()
        self.harness = Harness(
            {
                "DLGT_TEST_RESOLVED_RETENTION": "0",
                "DLGT_TEST_PAUSE_BEFORE_ANSWER_DELIVERY_MS": "400",
            }
        )
        h = self.harness
        session = h.create("codex", "ask", approvals="ask")["result"]["session"]["id"]
        h.wait_state(session, "blocked")
        answer = {"session": session, "request": "r1", "decision": "deny", "message": "no"}
        first = h.pending("session.answer", answer)
        time.sleep(0.1)
        duplicate = h.rpc("session.answer", answer)
        first = h.receive(first)
        for receipt in (first, duplicate):
            self.assertIs(receipt.get("result", {}).get("request", {}).get("reason_delivered"), True, receipt)
        h.wait_state(session, "idle")
        h.rpc("session.send", {"session": session, "request_id": "ask-alone", "prompt": "ask"})
        h.wait_state(session, "blocked")
        alone = h.rpc("session.answer", {"session": session, "request": "r2", "decision": "deny", "message": "no"})
        self.assertIs(alone.get("result", {}).get("request", {}).get("reason_delivered"), True, alone)

    def test_configuration_failures_keep_configuration_codes(self) -> None:
        h = self.harness
        (h.home / ".claude.json").mkdir()
        response = h.create("claude", "directory config")
        self.assertEqual(response.get("error", {}).get("code"), "INVALID_ARGUMENT", response)
        (h.home / ".claude.json").rmdir()

        def stdio_profiles(config: Path) -> dict:
            proxy = subprocess.run(
                [str(BIN), "rpc", "--stdio"],
                input=json.dumps({"id": "p", "method": "profile.list", "params": {}}) + "\n",
                env=dict(h.environment, DLGT_CONFIG=str(config)),
                capture_output=True,
                text=True,
                timeout=20,
            )
            return json.loads(next(line for line in proxy.stdout.splitlines() if line.strip()))

        directory = h.root / "config-directory"
        directory.mkdir()
        self.assertEqual(stdio_profiles(directory).get("error", {}).get("code"), "INVALID_ARGUMENT")
        scalar = h.root / "scalar.toml"
        scalar.write_text("profiles = 3\n")
        self.assertEqual(stdio_profiles(scalar).get("error", {}).get("code"), "INVALID_ARGUMENT")
        typo = h.root / "typo.toml"
        typo.write_text('[defualts.codex]\napprovals = "ask"\n')
        self.assertEqual(stdio_profiles(typo).get("error", {}).get("code"), "INVALID_ARGUMENT")

        missing = subprocess.run(
            [str(BIN), "profiles", "show", "missing"],
            env=dict(h.environment, DLGT_CONFIG=str(h.root / "none.toml")),
            capture_output=True,
            text=True,
            timeout=20,
        )
        self.assertIn('"NOT_FOUND"', missing.stdout + missing.stderr)

    def test_a_slow_codex_acknowledgement_returns_a_pending_receipt(self) -> None:
        h = self.harness
        release = h.root / "ack-release"
        started = time.monotonic()
        created = h.create("codex", "slow ack", {"DLGT_FAKE_DELAY_TURN_START_ACK": str(release)})
        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 8, elapsed)
        self.assertEqual(created.get("result", {}).get("submission"), "pending", created)
        session = created["result"]["session"]["id"]
        release.touch()
        final = h.wait_state(session, "idle", timeout=10)["result"]
        self.assertEqual(final["final_text"], "fake:slow ack", final)

    def test_settled_codex_turns_stop_reconciling(self) -> None:
        h = self.harness
        reads = h.root / "thread-reads"
        session = h.create("codex", "one", {"DLGT_FAKE_THREAD_READ_LOG": str(reads)})["result"]["session"]["id"]
        h.wait_state(session, "idle")
        for index in range(5):
            h.rpc("session.send", {"session": session, "request_id": f"quick-{index}", "prompt": f"quick {index}"})
            h.wait_state(session, "idle")
        h.rpc("session.send", {"session": session, "request_id": "holding", "prompt": "hold-reads"})
        h.wait_state(session, "busy")
        time.sleep(0.5)
        before = len(reads.read_text().split()) if reads.exists() else 0
        time.sleep(1.0)
        after = len(reads.read_text().split()) if reads.exists() else 0
        self.assertLessEqual(after - before, 6, "settled turns kept polling thread/read")

    def events_of(self, session: str) -> list:
        history = self.harness.rpc("session.fetch", {"session": session, "from_start": True})
        return [
            event.get("type")
            for bucket in history.get("result", {}).get("sessions", [])
            for event in bucket.get("events", [])
        ]

    def test_a_settled_cancel_announces_idle_once(self) -> None:
        h = self.harness
        for harness, extra in (("claude", {}), ("codex", {}), ("codex", {"DLGT_FAKE_INTERRUPT_REPLY_LAST": "1"})):
            session = h.create(harness, "hold-events", extra)["result"]["session"]["id"]
            h.wait_state(session, "busy")
            canceled = h.rpc("session.cancel", {"session": session, "timeout_ms": 3_000})
            self.assertEqual(canceled.get("result", {}).get("result", {}).get("status"), "canceled", canceled)
            events = self.events_of(session)
            self.assertEqual(events[events.index("session.canceling"):], ["session.canceling", "session.idle"], (harness, extra, events))

    def test_a_rejected_codex_start_during_cancel_fails_the_session(self) -> None:
        h = self.harness
        release = h.root / "reject-release"
        created = h.create(
            "codex",
            "first",
            {"DLGT_FAKE_DELAY_TURN_START_ACK": str(release), "DLGT_FAKE_REJECT_TURN_START": "1"},
        )
        self.assertEqual(created.get("result", {}).get("submission"), "pending", created)
        session = created["result"]["session"]["id"]
        cancel = h.pending("session.cancel", {"session": session, "timeout_ms": 4_000})
        time.sleep(0.3)
        release.touch()
        canceled = h.receive(cancel)
        state = h.wait_state(session, "failed")
        self.assertIn(state["result"]["status"], ("failed", "canceled"), (canceled, state))
        followup = h.rpc("session.send", {"session": session, "request_id": "after-reject", "prompt": "x"})
        self.assertEqual(followup.get("error", {}).get("code"), "SESSION_NOT_RUNNING", followup)

    def test_a_stop_can_be_forced_while_the_provider_ignores_it(self) -> None:
        h = self.harness
        session = h.create("claude", "first", {"DLGT_FAKE_IGNORE_TERM": "1"})["result"]["session"]["id"]
        h.wait_state(session, "idle")
        self.assertIn("result", h.rpc("session.stop", {"session": session}))
        h.wait_state(session, "stopping")
        forced = h.rpc("session.stop", {"session": session, "force": True})
        self.assertIn("result", forced, forced)
        h.wait_state(session, "stopped")

    def test_a_provider_exit_is_seen_while_an_escaped_process_holds_its_output(self) -> None:
        h = self.harness
        for harness in ("claude", "codex"):
            holder_file = h.root / f"{harness}-escaped.pid"
            session = h.create(
                harness,
                "first",
                {"DLGT_FAKE_HOLDER_PID_FILE": str(holder_file), "DLGT_FAKE_ESCAPE_HOLDER": "1"},
            )["result"]["session"]["id"]
            h.wait_state(session, "idle")
            h.rpc("session.send", {"session": session, "request_id": f"{harness}-escape", "prompt": "crash-hold"})
            h.wait_state(session, "failed", timeout=6)

    def test_create_returns_the_id_claude_rotated_to(self) -> None:
        h = self.harness
        created = h.create("claude", "rotate", {"DLGT_FAKE_ROTATE_AT_START": "1"})
        session = created["result"]["session"]["id"]
        self.assertIn("result", h.rpc("session.read", {"session": session}), created)
        h.wait_state(session, "idle")
        followup = h.rpc("session.send", {"session": session, "request_id": "after-rotate", "prompt": "next"})
        self.assertIn("result", followup, followup)
        if session.endswith("-rotated"):
            routed = subprocess.run(
                [str(BIN), "show", session.removesuffix("-rotated")],
                env=h.environment,
                capture_output=True,
                text=True,
                timeout=20,
            )
            self.assertIn(session, routed.stdout, routed.stdout + routed.stderr)
            retry = [str(BIN), "send", session.removesuffix("-rotated"), "--request-id", "cli-retry", "--", "again"]
            h.wait_state(session, "idle")
            first = subprocess.run(retry, env=h.environment, capture_output=True, text=True, timeout=30)
            second = subprocess.run(retry, env=h.environment, capture_output=True, text=True, timeout=30)
            self.assertEqual(first.returncode, 0, first.stdout + first.stderr)
            self.assertEqual(second.returncode, 0, second.stdout + second.stderr)
            self.assertIn('"replayed":true', second.stdout)

    def test_a_failed_create_never_fails_the_restart_that_replaced_it(self) -> None:
        for harness in ("claude", "codex"):
            self.harness.close()
            self.harness = Harness({"DLGT_TEST_PAUSE_BEFORE_SUBMIT_RESERVATION_MS": "1500"})
            h = self.harness
            create = h.pending(
                "session.create",
                {
                    "title": "create race",
                    "harness": harness,
                    "cwd": str(h.root),
                    "environment": h.provider_env(),
                    "request_id": f"create-race-{harness}",
                    "prompt": "hello",
                },
            )
            deadline = time.monotonic() + 5
            session = None
            while session is None and time.monotonic() < deadline:
                listed = h.rpc("session.list", {}).get("result", [])
                session = next((item["id"] for item in listed if item.get("state") == "idle"), None)
                time.sleep(0.05)
            self.assertIsNotNone(session, "the created Session never became idle")
            restarted = h.rpc(
                "session.restart",
                {"session": session, "environment": h.provider_env(), "startup_timeout_ms": 5_000},
            )
            self.assertIn("result", restarted, restarted)
            self.assertIn("error", h.receive(create))
            h.wait_state(session, "idle")
            followup = h.rpc("session.send", {"session": session, "request_id": "after-race", "prompt": "after"})
            self.assertIn("result", followup, (harness, followup))
            h.wait_state(session, "idle")
            h.rpc("session.stop", {"session": session, "force": True})
            stopped = h.wait_state(session, "stopped")
            self.assertIsNone(stopped.get("launch_failure"), (harness, stopped))

    def test_a_late_rotation_from_a_replaced_claude_never_renames_its_replacement(self) -> None:
        self.harness.close()
        self.harness = Harness({"DLGT_TEST_PAUSE_BEFORE_CLAUDE_REKEY_MS": "5000"})
        h = self.harness
        session = h.create("claude", "first")["result"]["session"]["id"]
        h.wait_state(session, "idle", timeout=10)
        rotating = h.rpc(
            "session.restart",
            {
                "session": session,
                "environment": h.provider_env({"DLGT_FAKE_ROTATE_AT_START": "1"}),
                "startup_timeout_ms": 5_000,
            },
        )
        self.assertIn("result", rotating, rotating)
        # The prompt makes the rotating process report its new ID; its rekey
        # is held past the next restart.
        h.pending("session.send", {"session": session, "request_id": "rotate", "prompt": "rotate"})
        time.sleep(0.3)
        replaced = h.rpc(
            "session.restart",
            {"session": session, "environment": h.provider_env(), "startup_timeout_ms": 10_000},
            timeout=20,
        )
        self.assertIn("result", replaced, replaced)
        time.sleep(5.5)
        h.wait_state(session, "idle")
        h.rpc("session.send", {"session": session, "request_id": "after-rotation", "prompt": "next"})
        final = h.wait_state(session, "idle", timeout=10)["result"]
        self.assertEqual(final["final_text"], "fake:next", final)
    def test_a_provider_that_closes_its_output_fails_the_session(self) -> None:
        h = self.harness
        for harness in ("claude", "codex"):
            session = h.create(harness, "first")["result"]["session"]["id"]
            h.wait_state(session, "idle")
            h.rpc("session.send", {"session": session, "request_id": f"{harness}-close", "prompt": "close-output"})
            failed = h.wait_state(session, "failed", timeout=8)
            self.assertIsNotNone(failed["result"], failed)

    def test_what_an_acp_agent_said_before_it_crashed_is_kept(self) -> None:
        h = self.harness
        agent = {"command": [sys.executable, str(REPO / "tests/fixtures/fake-acp.py")]}
        # The prompt worker and the exit race to record the text; every
        # attempt must keep it, and keep it once.
        for attempt in range(8):
            prompt = f"crash-{attempt}"
            session = h.create("fake-acp", prompt, title=f"acp {attempt}", harness_spec=agent)["result"]["session"]["id"]
            failed = h.wait_state(session, "failed")
            history = h.rpc("session.fetch", {"session": session, "from_start": True, "messages": 64})
            said = [
                message.get("text")
                for bucket in history["result"]["sessions"]
                for message in bucket.get("messages", [])
                if message.get("kind") == "assistant"
            ]
            self.assertEqual(said, [f"said:{prompt}"], history)
            self.assertEqual(failed["result"]["status"], "failed", failed)
            self.assertEqual(failed["result"]["final_text"], f"said:{prompt}", failed)

    def test_an_acp_agent_that_exits_after_end_turn_keeps_completed_result_and_usage(self) -> None:
        h = self.harness
        agent = {"command": [sys.executable, str(REPO / "tests/fixtures/fake-acp.py")]}
        for attempt in range(15):
            prompt = f"exit-{attempt}"
            session = h.create("fake-acp", prompt, title=f"acp exit {attempt}", harness_spec=agent)["result"]["session"]["id"]
            ended = h.wait_state(session, "failed")
            result = ended.get("result")
            self.assertIsNotNone(result, ended)
            self.assertEqual(result["status"], "completed", ended)
            self.assertEqual(result["final_text"], f"said:{prompt}", ended)
            self.assertEqual(result["usage"], {"input_tokens": 3, "output_tokens": 5}, ended)

    def test_output_from_a_dead_process_never_reaches_its_resumed_session(self) -> None:
        h = self.harness
        holder = h.root / "old-holder.pid"
        extra = {
            "DLGT_FAKE_HOLDER_PID_FILE": str(holder),
            "DLGT_FAKE_ESCAPE_HOLDER": "1",
            "DLGT_FAKE_ESCAPE_EMIT_AFTER": "5",
        }
        session = h.create("claude", "first", extra)["result"]["session"]["id"]
        h.wait_state(session, "idle")
        h.rpc("session.send", {"session": session, "request_id": "crash", "prompt": "crash-hold"})
        h.wait_state(session, "failed", timeout=6)
        resumed = h.rpc(
            "session.send",
            {
                "session": session,
                "resume": True,
                "request_id": "resume",
                "prompt": "hold-new",
                "cwd": str(h.root),
                "environment": h.provider_env(),
            },
        )
        self.assertIn("result", resumed, resumed)
        current = resumed["result"]["session"]["id"]
        time.sleep(5)
        state = h.state(current)
        self.assertEqual(state["session"]["state"], "busy", state)
        self.assertNotIn("OLD_PROCESS_RESULT", json.dumps(state), state)

    def resume_stopped(self, harness: str, extra: dict, prompt: str = "again") -> tuple[str, dict]:
        """Stop a Session after one execution, then resume it with `extra` set for the provider."""
        h = self.harness
        session = h.create(harness, "first")["result"]["session"]["id"]
        h.wait_state(session, "idle")
        h.rpc("session.stop", {"session": session})
        self.assertEqual(h.wait_state(session, "stopped")["execution_seq"], 1)
        resumed = h.rpc(
            "session.send",
            {
                "session": session,
                "resume": True,
                "request_id": f"resume-{harness}",
                "prompt": prompt,
                "cwd": str(h.root),
                "environment": h.provider_env(extra),
            },
        )
        return session, resumed

    def test_a_resume_that_fails_before_binding_leaves_the_retained_session_alone(self) -> None:
        h = self.harness
        session, resumed = self.resume_stopped("claude", {"DLGT_FAKE_NO_INIT": "1"})
        error = resumed.get("error", {})
        self.assertEqual(
            (
                error.get("code"),
                error.get("launch_id", "").startswith("internal:"),
                error.get("session_id"),
                error.get("session_state"),
            ),
            ("LAUNCH_FAILED", True, session, "stopped"),
            resumed,
        )
        retained = h.state(session)
        self.assertEqual((retained["session"]["state"], retained["execution_seq"]), ("stopped", 1), retained)
        launch = h.state(error["launch_id"])
        self.assertEqual(launch["session"]["state"], "failed", launch)

    def test_a_resume_that_fails_after_binding_fails_the_retained_session(self) -> None:
        h = self.harness
        session, resumed = self.resume_stopped("codex", {"DLGT_FAKE_REJECT_TURN_START": "1"})
        error = resumed.get("error", {})
        self.assertEqual(
            (error.get("code"), error.get("session_id"), "launch_id" in error),
            ("LAUNCH_FAILED", session, False),
            resumed,
        )
        continued = h.state(session)
        self.assertEqual((continued["session"]["state"], continued["execution_seq"]), ("failed", 2), continued)

    def history_of(self, session: str) -> dict:
        return self.harness.rpc("session.fetch", {"session": session, "from_start": True, "messages": 64})["result"]

    def test_a_resumed_codex_reusing_a_turn_id_reports_to_its_own_execution(self) -> None:
        h = self.harness
        # The resumed process numbers its turns from turn-1 again.
        session, resumed = self.resume_stopped("codex", {}, prompt="review-deny again")
        self.assertIn("result", resumed, resumed)
        final = h.wait_state(session, "idle")["result"]
        self.assertEqual((final["execution_seq"], final["final_text"]), (2, "fake:review-deny again"), final)
        history = self.history_of(session)
        said = [
            (message.get("kind"), message.get("execution_seq"))
            for bucket in history["sessions"]
            for message in bucket.get("messages", [])
            if message.get("kind") in ("assistant", "approval")
        ]
        self.assertEqual(said, [("assistant", 1), ("approval", 2), ("assistant", 2)], history)
        denied = [
            (result.get("execution_seq"), result.get("denied_requests"))
            for bucket in history["sessions"]
            for result in bucket.get("results", [])
        ]
        self.assertEqual(denied, [(1, 0), (2, 1)], history)

    def test_an_error_never_reports_a_launch_id_as_the_session_id(self) -> None:
        h = self.harness
        sent = h.rpc("session.send", {"session": "internal:ABCDEFGH", "request_id": "launch-id", "prompt": "hi"})
        error = sent.get("error", {})
        self.assertEqual(error.get("code"), "SESSION_NOT_RUNNING", sent)
        self.assertNotIn("session_id", error, sent)

    def test_a_conflicting_claude_rotation_fails_and_stops_the_process(self) -> None:
        h = self.harness
        target = h.create("claude", "first")["result"]["session"]["id"]
        h.wait_state(target, "idle")
        h.rpc("session.stop", {"session": target})
        h.wait_state(target, "stopped")

        pid_file = h.root / "conflict-claude.pid"
        conflict = h.create(
            "claude",
            "clash",
            {
                "DLGT_FAKE_ROTATE_TO": target.removeprefix("claude:"),
                "DLGT_FAKE_PID_FILE": str(pid_file),
            },
        )["result"]["session"]["id"]
        h.wait_state(conflict, "failed", timeout=10)

        pid = int(pid_file.read_text().strip())
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.05)
        else:
            self.fail(f"conflicting Claude process {pid} stayed alive after rotation conflict")

        # The stopped target was never stolen and can now be resumed cleanly alone.
        resumed = h.rpc(
            "session.send",
            {
                "session": target,
                "resume": True,
                "request_id": "resume-after-conflict",
                "prompt": "second",
                "environment": h.provider_env(),
            },
        )
        self.assertIn("result", resumed, resumed)
        h.wait_state(target, "idle", timeout=10)
        self.assertEqual(h.state(conflict)["session"]["state"], "failed")

    def test_a_conflicting_pre_publish_claude_init_fails_and_stops_the_process(self) -> None:
        h = self.harness
        target = h.create("claude", "first")["result"]["session"]["id"]
        h.wait_state(target, "idle")
        h.rpc("session.stop", {"session": target})
        h.wait_state(target, "stopped")

        pid_file = h.root / "conflict-init-claude.pid"
        created = h.rpc(
            "session.create",
            {
                "title": "pre-publish conflict",
                "harness": "claude",
                "cwd": str(h.root),
                "environment": h.provider_env(
                    {
                        "DLGT_FAKE_INIT_ON_START": "1",
                        "DLGT_FAKE_INIT_ONCE": "1",
                        "DLGT_FAKE_ROTATE_TO": target.removeprefix("claude:"),
                        "DLGT_FAKE_PID_FILE": str(pid_file),
                    }
                ),
                "request_id": "pre-publish-conflict",
                "prompt": "clash",
            },
        )
        self.assertEqual(created.get("error", {}).get("code"), "LAUNCH_FAILED", created)

        pid = int(pid_file.read_text().strip())
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.05)
        else:
            self.fail(f"conflicting pre-publish Claude process {pid} stayed alive")

        resumed = h.rpc(
            "session.send",
            {
                "session": target,
                "resume": True,
                "request_id": "resume-after-pre-publish-conflict",
                "prompt": "second",
                "environment": h.provider_env(),
            },
        )
        self.assertIn("result", resumed, resumed)
        h.wait_state(target, "idle", timeout=10)

    def test_a_resume_that_rotates_before_publishing_keeps_the_retained_history(self) -> None:
        h = self.harness
        created = h.create("claude", "first")["result"]
        original = created["session"]["id"]
        cursor = created["cursor"]
        h.wait_state(original, "idle")
        h.rpc("session.stop", {"session": original})
        h.wait_state(original, "stopped")

        resumed = h.rpc(
            "session.send",
            {
                "session": original,
                "resume": True,
                "request_id": "resume-pre-publish-rotate",
                "prompt": "second",
                "environment": h.provider_env(
                    {
                        "DLGT_FAKE_INIT_ON_START": "1",
                        "DLGT_FAKE_INIT_ONCE": "1",
                        "DLGT_FAKE_ROTATE_AT_START": "1",
                    }
                ),
            },
        )
        self.assertIn("result", resumed, resumed)
        rotated = f"{original}-rotated"
        h.wait_state(rotated, "idle", timeout=10)
        by_old = h.state(original)
        by_new = h.state(rotated)
        self.assertEqual((by_old["session"]["state"], by_old["execution_seq"]), ("idle", 2), by_old)
        self.assertEqual((by_new["session"]["state"], by_new["execution_seq"]), ("idle", 2), by_new)
        fetched = h.rpc("session.fetch", {"session": rotated, "cursor": cursor})
        seqs = [item["execution_seq"] for item in fetched["result"]["sessions"][0]["results"]]
        self.assertEqual(seqs, [1, 2], fetched)

    def test_a_stalled_claude_write_still_returns_a_pending_receipt(self) -> None:
        h = self.harness
        pid_file = h.root / "claude.pid"
        session = h.create("claude", "first", {"DLGT_FAKE_PID_FILE": str(pid_file)})["result"]["session"]["id"]
        h.wait_state(session, "idle")
        provider = int(pid_file.read_text())
        os.kill(provider, signal.SIGSTOP)
        try:
            started = time.monotonic()
            sent = h.rpc(
                "session.send",
                {"session": session, "request_id": "stalled", "prompt": "x" * 300_000},
                timeout=20,
            )
            self.assertLess(time.monotonic() - started, 8, sent)
            self.assertEqual(sent.get("result", {}).get("submission"), "pending", str(sent)[:300])
        finally:
            os.kill(provider, signal.SIGCONT)

    def test_output_readers_end_after_an_escaped_holder_outlives_the_provider(self) -> None:
        h = self.harness

        def threads() -> int:
            task_dir = Path(f"/proc/{h.server.pid}/task")
            if task_dir.exists():
                return len(list(task_dir.iterdir()))
            listing = subprocess.run(
                ["ps", "-M", "-p", str(h.server.pid)], check=False, capture_output=True, text=True
            ).stdout
            return len(listing.splitlines()) - 1

        baseline = threads()
        for harness in ("claude", "codex"):
            holder_file = h.root / f"{harness}-reader.pid"
            session = h.create(
                harness,
                "first",
                {"DLGT_FAKE_HOLDER_PID_FILE": str(holder_file), "DLGT_FAKE_ESCAPE_HOLDER": "1"},
            )["result"]["session"]["id"]
            h.wait_state(session, "idle")
            h.rpc("session.send", {"session": session, "request_id": f"{harness}-reader", "prompt": "crash-hold"})
            h.wait_state(session, "failed", timeout=6)
        time.sleep(1.5)
        self.assertLessEqual(threads(), baseline, "provider output readers outlived their exit")

    def test_a_panic_inside_the_hub_aborts_the_daemon_and_the_reaper_stops_its_providers(self) -> None:
        self.harness.close()
        h = self.harness = Harness({"DLGT_TEST_PANIC_IN_HUB": "session.cancel"})
        member_file = h.root / "group-member.pid"
        session = h.create("claude", "hold", {"DLGT_FAKE_GROUP_MEMBER_PID_FILE": str(member_file)})["result"]["session"]["id"]
        h.wait_state(session, "busy")
        # The member ignores stdin, so once the daemon is gone only the
        # Reaper's kill of the provider's whole process group stops it.
        provider_group = os.getpgid(int(member_file.read_text()))

        def cli(*args: str) -> dict:
            done = subprocess.run([str(BIN), *args], env=h.environment, capture_output=True, text=True, timeout=30)
            return json.loads(done.stdout)

        in_flight = cli("cancel", session)
        try:
            status = h.server.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.fail(f"the daemon kept serving after a panic inside the Hub: {in_flight}")
        self.assertTrue(group_stopped(provider_group), f"the provider's process group {provider_group} outlived the daemon")
        # `answer` never starts a daemon: it calls the socket the aborted one left.
        later = cli("answer", session, "r1", "--allow")

        self.assertEqual(status, -signal.SIGABRT, (h.root / "daemon.log").read_text())
        self.assertEqual(in_flight.get("error", {}).get("code"), "RPC_UNAVAILABLE", in_flight)
        self.assertEqual(later.get("error", {}).get("code"), "RPC_UNAVAILABLE", later)

    def test_a_panic_inside_a_provider_projection_leaves_the_provider_to_the_reaper(self) -> None:
        self.harness.close()
        with tempfile.TemporaryDirectory(prefix="dlgt-reaper-") as scratch:
            reaper_log = Path(scratch) / "commands"
            h = self.harness = Harness(
                {"DLGT_TEST_PANIC_IN_PROJECTION": "session.cancel", "DLGT_TEST_REAPER_LOG": str(reaper_log)}
            )
            member_file = h.root / "group-member.pid"
            session = h.create("claude", "hold", {"DLGT_FAKE_GROUP_MEMBER_PID_FILE": str(member_file)})["result"]["session"]["id"]
            h.wait_state(session, "busy")
            provider_group = os.getpgid(int(member_file.read_text()))

            in_flight = h.pending("session.cancel", {"session": session})
            try:
                status = h.server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.fail("the daemon kept serving after a panic inside a provider projection")
            finally:
                in_flight.close()
            self.assertTrue(group_stopped(provider_group), f"the provider's process group {provider_group} outlived the daemon")
            commands = reaper_log.read_text().split()

        self.assertEqual(status, -signal.SIGABRT, (h.root / "daemon.log").read_text())
        self.assertIn(f"+{provider_group}", commands)
        # Dropping the process handle while unwinding would deregister the
        # group before the abort, leaving the provider to the daemon's own
        # kill instead of the Reaper's.
        self.assertNotIn(f"-{provider_group}", commands)

    def test_a_create_never_submits_to_the_restart_that_replaced_it(self) -> None:
        for harness in ("claude", "codex"):
            self.harness.close()
            self.harness = Harness({"DLGT_TEST_PAUSE_BEFORE_INITIAL_SUBMIT_MS": "1500"})
            h = self.harness
            create = h.pending(
                "session.create",
                {
                    "title": "create submit race",
                    "harness": harness,
                    "cwd": str(h.root),
                    "environment": h.provider_env(),
                    "request_id": f"create-submit-{harness}",
                    "prompt": "hold-old-create",
                },
            )
            deadline = time.monotonic() + 5
            session = None
            while session is None and time.monotonic() < deadline:
                listed = h.rpc("session.list", {}).get("result", [])
                session = next((item["id"] for item in listed if item.get("state") == "idle"), None)
                time.sleep(0.05)
            self.assertIsNotNone(session)
            restarted = h.rpc(
                "session.restart",
                {"session": session, "environment": h.provider_env(), "startup_timeout_ms": 5_000},
            )
            self.assertIn("result", restarted, restarted)
            self.assertIn("error", h.receive(create))
            followup = h.rpc("session.send", {"session": session, "request_id": "replacement", "prompt": "mine"})
            self.assertIn("result", followup, (harness, followup))

    def create_paused_before_initial_submit(self, harness: str, request_id: str) -> tuple[socket.socket, str]:
        """Start a create that pauses before its initial submit; return it and its idle Session."""
        self.harness.close()
        self.harness = Harness({"DLGT_TEST_PAUSE_BEFORE_INITIAL_SUBMIT_MS": "1500"})
        h = self.harness
        create = h.pending(
            "session.create",
            {
                "title": "create pause",
                "harness": harness,
                "cwd": str(h.root),
                "environment": h.provider_env(),
                "request_id": request_id,
                "prompt": "mine",
            },
        )
        deadline = time.monotonic() + 5
        session = None
        while session is None and time.monotonic() < deadline:
            listed = h.rpc("session.list", {}).get("result", [])
            session = next((item["id"] for item in listed if item.get("state") == "idle"), None)
            time.sleep(0.05)
        self.assertIsNotNone(session, "the created Session never became idle")
        return create, session

    def test_a_create_never_stops_the_execution_another_request_started_first(self) -> None:
        for harness in ("claude", "codex"):
            create, session = self.create_paused_before_initial_submit(harness, f"create-busy-{harness}")
            h = self.harness
            other = h.rpc("session.send", {"session": session, "request_id": "other", "prompt": "hold-other"})
            self.assertIn("result", other, (harness, other))
            created = h.receive(create)
            self.assert_refused_create(created, "SESSION_BUSY", session)
            self.assertEqual(h.state(session)["session"]["state"], "busy", harness)
            steered = h.rpc(
                "session.send",
                {"session": session, "request_id": "steer", "prompt": "done", "steer": True},
            )
            self.assertIn("result", steered, (harness, steered))
            latest = h.wait_state(session, "idle")
            self.assertEqual(
                (latest["execution_seq"], latest["result"]["status"], latest["result"]["final_text"]),
                (1, "completed", "fake:done"),
                (harness, latest),
            )

    def test_a_create_never_answers_for_the_request_another_prompt_opened_first(self) -> None:
        create, session = self.create_paused_before_initial_submit("codex", "create-blocked")
        h = self.harness
        other = h.rpc("session.send", {"session": session, "request_id": "other", "prompt": "ask-other"})
        self.assertIn("result", other, other)
        h.wait_state(session, "blocked")
        created = h.receive(create)
        self.assert_refused_create(created, "SESSION_BLOCKED", session)
        state = h.state(session)
        self.assertEqual(
            (state["session"]["state"], [request["id"] for request in state["requests"]]),
            ("blocked", ["r1"]),
            state,
        )
        answered = h.rpc("session.answer", {"session": session, "request": "r1", "decision": "allow"})
        self.assertIn("result", answered, answered)
        latest = h.wait_state(session, "idle")
        self.assertEqual(
            (latest["execution_seq"], latest["result"]["status"], latest["result"]["final_text"]),
            (1, "completed", "allowed"),
            latest,
        )

    def assert_refused_create(self, created: dict, code: str, session: str) -> None:
        """A create whose prompt lost its Session names it, and nothing else."""
        error = created.get("error", {})
        self.assertEqual((error.get("code"), error.get("session_id")), (code, session), created)
        for absent in ("launch_id", "detail", "hint", "action"):
            self.assertNotIn(absent, error, created)

    def test_a_create_whose_restart_is_still_starting_is_a_launch_failure(self) -> None:
        create, session = self.create_paused_before_initial_submit("codex", "create-starting")
        h = self.harness
        release = h.root / "initialize-release"
        restart = h.pending(
            "session.restart",
            {
                "session": session,
                "environment": h.provider_env({"DLGT_FAKE_HOLD_INITIALIZE": str(release)}),
                "startup_timeout_ms": 10_000,
            },
        )
        h.wait_state(session, "starting")
        created = h.receive(create)
        self.assertEqual(created.get("error", {}).get("code"), "LAUNCH_FAILED", created)
        self.assertEqual(h.state(session)["session"]["state"], "starting")
        release.touch()
        restarted = h.receive(restart)
        self.assertIn("result", restarted, restarted)
        followup = h.rpc("session.send", {"session": session, "request_id": "after", "prompt": "after"})
        self.assertIn("result", followup, followup)
        latest = h.wait_state(session, "idle")
        self.assertEqual(
            (latest["execution_seq"], latest["result"]["final_text"], latest.get("launch_failure")),
            (1, "fake:after", None),
            latest,
        )

    def test_watch_prints_each_result_before_the_next_execution(self) -> None:
        h = self.harness
        session = h.create("codex", "one")["result"]["session"]["id"]
        h.wait_state(session, "idle")
        for index in range(2, 8):
            h.rpc("session.send", {"session": session, "request_id": f"watch-{index}", "prompt": f"run {index}"})
            h.wait_state(session, "idle")
        watched = subprocess.run(
            [str(BIN), "watch", session, "--from-start", "--until-idle"],
            env=h.environment,
            capture_output=True,
            text=True,
            timeout=30,
        )
        executions = []
        for line in watched.stdout.splitlines():
            if line.startswith("[exec "):
                executions.append((int(line.split("]")[0][6:]), " done " in line))
        for (seq, done), (next_seq, _) in zip(executions, executions[1:]):
            if next_seq != seq:
                self.assertTrue(done, watched.stdout)
        self.assertEqual(sum(done for _, done in executions), 7, watched.stdout)

    def test_profile_home_expands_persists_across_restart_and_resume_and_unsets_default(self) -> None:
        h = self.harness
        config_path = h.root / "account-homes.toml"
        config_path.write_text(
            "\n".join(
                [
                    "[defaults.codex]",
                    'unset_env = ["CODEX_HOME"]',
                    "",
                    "[profiles.codex-pfn]",
                    'harness = "codex"',
                    'home = "~/.codex-pfn"',
                    "",
                    "[profiles.claude-personal]",
                    'harness = "claude"',
                    'home = "default"',
                    "",
                ]
            ),
            encoding="utf-8",
        )
        cli_env = dict(h.environment)
        cli_env["DLGT_CONFIG"] = str(config_path)
        cli_env["CODEX_HOME"] = str(h.root / "inherited-codex")
        cli_env["CLAUDE_CONFIG_DIR"] = str(h.root / "inherited-claude")
        cli_env["CLAUDECODE"] = "1"
        cli_env["CLAUDE_CODE_SESSION_ID"] = "parent-session"

        def run_cli(*args: str, env_override: dict[str, str] | None = None) -> dict:
            env = dict(cli_env)
            if env_override is not None:
                env.update(env_override)
            completed = subprocess.run(
                [str(BIN), *args],
                cwd=h.root,
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )
            self.assertEqual(completed.returncode, 0, f"{args}: {completed.stdout}\n{completed.stderr}")
            return json.loads(completed.stdout)

        expected_codex_home = str(h.home / ".codex-pfn")
        created = run_cli(
            "new",
            "--title",
            "pfn codex",
            "--profile",
            "codex-pfn",
            "--request-id",
            "home-codex-1",
            "--",
            "hello",
        )
        codex_id = created["session"]["id"]
        self.assertEqual(created["session"].get("home"), expected_codex_home)
        self.assertTrue((h.home / ".codex-pfn" / "config.toml").exists())
        self.assertFalse((h.root / "inherited-codex" / "config.toml").exists())

        shown = run_cli("show", codex_id)
        self.assertEqual(
            shown.get("resume_command"),
            f"CODEX_HOME={expected_codex_home} codex resume {codex_id.removeprefix('codex:')}",
        )
        h.wait_state(codex_id, "idle")

        # Restart from a clean shell without CODEX_HOME; Session retains its custom home.
        clean_shell = dict(h.environment)
        clean_shell.pop("CODEX_HOME", None)
        clean_shell["DLGT_CONFIG"] = str(config_path)
        restarted = subprocess.run(
            [str(BIN), "restart", codex_id],
            cwd=h.root,
            env=clean_shell,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(restarted.returncode, 0, restarted.stdout + restarted.stderr)
        restarted_json = json.loads(restarted.stdout)
        self.assertEqual(restarted_json["session"].get("home"), expected_codex_home)

        # Stop and resume without --profile; retained Session still keeps its custom home.
        run_cli("stop", codex_id)
        resumed = subprocess.run(
            [str(BIN), "send", codex_id, "--resume", "--request-id", "home-codex-2", "--", "again"],
            cwd=h.root,
            env=clean_shell,
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(resumed.returncode, 0, resumed.stdout + resumed.stderr)
        resumed_json = json.loads(resumed.stdout)
        self.assertEqual(resumed_json["session"].get("home"), expected_codex_home)

        # `home = "default"` unsets inherited CLAUDE_CONFIG_DIR and uses HOME/.claude.json.
        claude_created = run_cli(
            "new",
            "--title",
            "personal claude",
            "--profile",
            "claude-personal",
            "--request-id",
            "home-claude-1",
            "--",
            "hello",
        )
        claude_id = claude_created["session"]["id"]
        self.assertNotIn("home", claude_created["session"])
        self.assertTrue((h.home / ".claude.json").exists())
        self.assertFalse((h.root / "inherited-claude" / ".claude.json").exists())
        claude_shown = run_cli("show", claude_id)
        self.assertEqual(
            claude_shown.get("resume_command"),
            f"claude --resume {claude_id.removeprefix('claude:')}",
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
