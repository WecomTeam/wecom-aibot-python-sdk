import json
import unittest
from unittest.mock import AsyncMock

from aibot.ws import WsConnectionManager


class _DummyLogger:
    def debug(self, *args, **kwargs):
        pass

    def info(self, *args, **kwargs):
        pass

    def warn(self, *args, **kwargs):
        pass

    def error(self, *args, **kwargs):
        pass


class _FakeWebSocket:
    def __init__(self):
        self.open = True
        self.send = AsyncMock()


class WsSendEncodingTest(unittest.IsolatedAsyncioTestCase):
    async def test_send_preserves_utf8_chinese_in_template_card(self):
        manager = WsConnectionManager(logger=_DummyLogger())
        fake_ws = _FakeWebSocket()
        manager._ws = fake_ws

        frame = {
            "cmd": "aibot_send_msg",
            "headers": {"req_id": "req-1"},
            "body": {
                "chatid": "chat-1",
                "msgtype": "template_card",
                "template_card": {
                    "card_type": "news_notice",
                    "main_title": {
                        "title": "你好",
                        "desc": "测试卡片描述",
                    },
                },
            },
        }

        await manager.send(frame)

        fake_ws.send.assert_awaited_once()
        payload = fake_ws.send.await_args.args[0]
        self.assertIn("你好", payload)
        self.assertIn("测试卡片描述", payload)
        self.assertNotIn("\\u4f60\\u597d", payload)
        self.assertEqual(json.loads(payload), frame)


if __name__ == "__main__":
    unittest.main()
