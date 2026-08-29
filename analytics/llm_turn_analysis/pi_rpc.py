from __future__ import annotations

import json
import os
import select
import shutil
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any


class PiRpcError(RuntimeError):
    pass


class PiRpcEvaluator:
    def __init__(self, config: dict[str, str]) -> None:
        self.config = config
        self.process: subprocess.Popen[bytes] | None = None
        self.agent_dir: Path | None = None
        self.stderr_file: Any = None
        self.buffer = b""
        self.events: list[dict[str, Any]] = []
        self.request_id = 0
        self.system_prompt = ""

    def start_turn(
        self,
        system_prompt: str,
        user_prompt: str,
        timeout: int,
    ) -> tuple[str, int]:
        self._ensure_process(system_prompt)
        self.events.clear()
        self._command({"type": "new_session"}, timeout)
        return self._prompt(user_prompt, timeout)

    def continue_turn(self, prompt: str, timeout: int) -> tuple[str, int]:
        if not self.process:
            raise PiRpcError("Pi RPC process is not running")
        return self._prompt(prompt, timeout)

    def usage(self, timeout: int = 10) -> tuple[int, int]:
        data = self._command({"type": "get_session_stats"}, timeout)
        tokens = data.get("tokens", {})
        input_tokens = sum(
            int(tokens.get(name, 0) or 0)
            for name in ("input", "cacheRead", "cacheWrite")
        )
        return input_tokens, int(tokens.get("output", 0) or 0)

    def close(self) -> None:
        process = self.process
        self.process = None
        if process and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
        if self.stderr_file:
            self.stderr_file.close()
            self.stderr_file = None
        if self.agent_dir:
            shutil.rmtree(self.agent_dir, ignore_errors=True)
            self.agent_dir = None
        self.buffer = b""
        self.events.clear()

    def _ensure_process(self, system_prompt: str) -> None:
        if self.process and self.process.poll() is None and self.system_prompt == system_prompt:
            return
        self.close()
        command = shutil.which(self.config.get("command", "pi"))
        if not command:
            raise PiRpcError("Pi executable was not found")

        self.agent_dir = Path(tempfile.mkdtemp(prefix="pi-evaluator-"))
        model = {
            "id": self.config["model"],
            "name": self.config["model"],
            "reasoning": True,
            "contextWindow": int(self.config.get("context_window", "272000")),
            "maxTokens": int(self.config.get("max_tokens", "32768")),
            "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
        }
        service_tier = self.config.get("service_tier", "")
        if service_tier:
            model["samplingParams"] = {"service_tier": service_tier}
        models = {
            "providers": {
                self.config["model_provider"]: {
                    "baseUrl": self.config["base_url"].rstrip("/"),
                    "api": "openai-responses",
                    "apiKey": "$PI_NEWAPI_API_KEY",
                    "authHeader": True,
                    "models": [model],
                }
            }
        }
        (self.agent_dir / "models.json").write_text(
            json.dumps(models, ensure_ascii=False),
            encoding="utf-8",
        )
        (self.agent_dir / "settings.json").write_text(
            json.dumps({"enableInstallTelemetry": False, "defaultTools": []}),
            encoding="utf-8",
        )
        stderr_path = self.agent_dir / "stderr.log"
        self.stderr_file = stderr_path.open("w+b")
        environment = os.environ.copy()
        environment.update(
            {
                "PI_CODING_AGENT_DIR": str(self.agent_dir),
                "PI_NEWAPI_API_KEY": self.config["api_key"],
                "PI_SKIP_VERSION_CHECK": "1",
            }
        )
        arguments = [
            command,
            "--mode",
            "rpc",
            "--offline",
            "--no-session",
            "--no-tools",
            "--no-extensions",
            "--no-skills",
            "--no-prompt-templates",
            "--no-context-files",
            "--provider",
            self.config["model_provider"],
            "--model",
            self.config["model"],
            "--thinking",
            self.config.get("reasoning", "medium"),
            "--system-prompt",
            system_prompt,
        ]
        self.process = subprocess.Popen(
            arguments,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self.stderr_file,
            cwd=self.agent_dir,
            env=environment,
            bufsize=0,
        )
        self.system_prompt = system_prompt

    def _prompt(self, prompt: str, timeout: int) -> tuple[str, int]:
        started_at = time.monotonic()
        try:
            self._command({"type": "prompt", "message": prompt}, timeout)
            self._wait_for("agent_settled", timeout)
            data = self._command({"type": "get_last_assistant_text"}, 10)
        except Exception:
            self._abort()
            raise
        text = data.get("text")
        if not isinstance(text, str) or not text.strip():
            raise PiRpcError("Pi returned no assistant text")
        return text, int((time.monotonic() - started_at) * 1000)

    def _command(self, value: dict[str, Any], timeout: int) -> dict[str, Any]:
        self.request_id += 1
        request_id = str(self.request_id)
        message = {"id": request_id, **value}
        self._send(message)
        deadline = time.monotonic() + timeout
        while True:
            result = self._read(deadline)
            if result.get("type") != "response":
                self.events.append(result)
                continue
            if str(result.get("id", "")) != request_id:
                raise PiRpcError("Pi returned an unexpected response id")
            if not result.get("success"):
                error = result.get("error") or result.get("message") or "unknown RPC error"
                raise PiRpcError(str(error))
            data = result.get("data", {})
            return data if isinstance(data, dict) else {}

    def _wait_for(self, event_type: str, timeout: int) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while True:
            for index, event in enumerate(self.events):
                if event.get("type") == event_type:
                    return self.events.pop(index)
            event = self._read(deadline)
            if event.get("type") == event_type:
                return event
            self.events.append(event)

    def _send(self, value: dict[str, Any]) -> None:
        if not self.process or self.process.poll() is not None or not self.process.stdin:
            raise PiRpcError(self._process_error())
        payload = json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        try:
            self.process.stdin.write(payload + b"\n")
            self.process.stdin.flush()
        except BrokenPipeError:
            raise PiRpcError(self._process_error()) from None

    def _read(self, deadline: float) -> dict[str, Any]:
        if not self.process or not self.process.stdout:
            raise PiRpcError("Pi RPC process is not running")
        while b"\n" not in self.buffer:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("Pi RPC request timed out")
            readable, _, _ = select.select([self.process.stdout], [], [], remaining)
            if not readable:
                raise TimeoutError("Pi RPC request timed out")
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                raise PiRpcError(self._process_error())
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b"\n", 1)
        if line.endswith(b"\r"):
            line = line[:-1]
        try:
            value = json.loads(line)
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise PiRpcError(f"Pi returned invalid JSONL: {error}") from None
        if not isinstance(value, dict):
            raise PiRpcError("Pi returned a non-object JSONL record")
        return value

    def _abort(self) -> None:
        try:
            self._send({"type": "abort"})
        except PiRpcError:
            pass
        self.close()

    def _process_error(self) -> str:
        if not self.process:
            return "Pi RPC process is not running"
        return_code = self.process.poll()
        details = ""
        if self.stderr_file:
            self.stderr_file.flush()
            self.stderr_file.seek(0)
            details = self.stderr_file.read().decode("utf-8", errors="replace")[-2000:].strip()
        message = f"Pi RPC process exited with code {return_code}"
        return f"{message}: {details}" if details else message

    def __del__(self) -> None:
        self.close()
