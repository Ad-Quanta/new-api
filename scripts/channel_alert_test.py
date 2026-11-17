import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import channel_alert


class ChannelAlertCardTest(unittest.TestCase):
    def test_run_emits_normal_window(self):
        cfg = {
            "report": {"window_seconds": 1800, "max_rows": 5000},
            "channel_names": {},
        }
        rows = [(1, 2, "", "model-a", 1, 1, 0)]
        with (
            patch.object(channel_alert, "fetch_logs", return_value=rows),
            patch.object(channel_alert, "emit") as emit,
            patch.object(channel_alert.time, "time", return_value=1800),
        ):
            channel_alert.run(cfg, False)

        emit.assert_called_once()
        self.assertIn("🟢", emit.call_args.args[2])

    def test_normal_card_is_compact(self):
        title, text = channel_alert.build_card(
            {"1": "Provider"},
            0,
            1800,
            {1: {"errs": 0, "oks": 10, "zts": 0}},
            {},
            [],
            0,
            10,
        )

        self.assertIn("🟢", title)
        self.assertIn("**请求 10　失败 0**", text)
        self.assertNotIn("Top", text)
        self.assertNotIn("Provider", text)

    def test_error_card_shows_channel_name_and_id(self):
        title, text = channel_alert.build_card(
            {"29": "SuperToken"},
            0,
            1800,
            {29: {"errs": 2, "oks": 8, "zts": 0}},
            {29: {("503", "upstream error"): {"model-a": 2}}},
            [],
            2,
            8,
        )

        self.assertIn("🔴", title)
        self.assertIn("SuperToken（#29）", text)
        self.assertIn("失败 **2 / 10（20.0%）**", text)
        self.assertIn("`503 upstream error ×2`", text)

    def test_zero_token_only_card_uses_warning_status(self):
        zero = [{"channel_id": 26, "count": 20, "total": 100, "ratio": 0.2, "models": {"model-a": 20}}]
        title, text = channel_alert.build_card(
            {},
            0,
            1800,
            {26: {"errs": 0, "oks": 100, "zts": 20}},
            {},
            zero,
            0,
            100,
        )

        self.assertIn("🟠", title)
        self.assertIn("未知渠道（#26）", text)
        self.assertIn("零 Token **20 / 100（20.0%）**", text)

    def test_empty_window_is_not_reported_as_healthy(self):
        title, text = channel_alert.build_card({}, 0, 1800, {}, {}, [], 0, 0)

        self.assertIn("⚪", title)
        self.assertIn("没有消费或错误日志", text)
        self.assertNotIn("🟢", text)

    def test_stale_cached_names_are_used_when_api_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            health_path = Path(directory) / "health.json"
            health_path.write_text(
                '{"channel_names": {"29": "Cached"}, "channel_names_updated_at": 1}',
                encoding="utf-8",
            )
            cfg = {
                "health_file": str(health_path),
                "new_api": {"base_url": "http://localhost", "access_token": "secret"},
            }
            with patch.object(channel_alert, "fetch_channel_names", side_effect=RuntimeError("offline")):
                names = channel_alert.get_channel_names(cfg, 10000, False)

        self.assertEqual(names, {"29": "Cached"})


if __name__ == "__main__":
    unittest.main()
