import tempfile
import unittest
from pathlib import Path

from pi_rpc import PiRpcEvaluator


FAKE_PI = r'''#!/usr/bin/env python3
import json
import sys

prompt_count = 0


def send(value):
    sys.stdout.write(json.dumps(value, ensure_ascii=False) + "\n")
    sys.stdout.flush()


for line in sys.stdin:
    command = json.loads(line)
    command_type = command["type"]
    response = {
        "id": command.get("id"),
        "type": "response",
        "command": command_type,
        "success": True,
    }
    if command_type == "new_session":
        prompt_count = 0
        response["data"] = {"cancelled": False}
        send(response)
    elif command_type == "prompt":
        prompt_count += 1
        send(response)
        if command["message"] == "timeout":
            continue
        send({"type": "agent_start", "text": "before after"})
        send({"type": "agent_end", "messages": [], "willRetry": False})
        send({"type": "agent_settled"})
    elif command_type == "get_last_assistant_text":
        response["data"] = {"text": f"response-{prompt_count}"}
        send(response)
    elif command_type == "get_session_stats":
        response["data"] = {
            "tokens": {
                "input": prompt_count * 10,
                "cacheRead": prompt_count * 20,
                "cacheWrite": prompt_count * 3,
                "output": prompt_count * 4,
            }
        }
        send(response)
    elif command_type == "abort":
        send(response)
'''


class PiRpcTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        command = Path(self.temp_dir.name) / "fake-pi"
        command.write_text(FAKE_PI, encoding="utf-8")
        command.chmod(0o755)
        self.client = PiRpcEvaluator(
            {
                "command": str(command),
                "model_provider": "newapi",
                "base_url": "http://new-api.test/v1",
                "model": "gpt-test",
                "api_key": "test-key",
                "provider": "pi_agent",
                "reasoning": "medium",
                "service_tier": "fast",
            }
        )

    def tearDown(self) -> None:
        self.client.close()
        self.temp_dir.cleanup()

    def test_process_reuses_rpc_and_resets_session_between_turns(self) -> None:
        text, _ = self.client.start_turn("system", "first", 2)
        self.assertEqual(text, "response-1")
        text, _ = self.client.continue_turn("repair", 2)
        self.assertEqual(text, "response-2")
        self.assertEqual(self.client.usage(), (66, 8))

        process_id = self.client.process.pid
        text, _ = self.client.start_turn("system", "second", 2)
        self.assertEqual(text, "response-1")
        self.assertEqual(self.client.process.pid, process_id)
        self.assertEqual(self.client.usage(), (33, 4))

    def test_timeout_restarts_process_on_next_turn(self) -> None:
        with self.assertRaises(TimeoutError):
            self.client.start_turn("system", "timeout", 1)
        self.assertIsNone(self.client.process)

        text, _ = self.client.start_turn("system", "recovered", 2)
        self.assertEqual(text, "response-1")


if __name__ == "__main__":
    unittest.main()
