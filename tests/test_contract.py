"""Автоматические тесты этапов 1 и 3: /health, валидация и преобразование свечи в HOLD."""

from __future__ import annotations

import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch

from app.config import Config
from app.main import health
from app.messages import heartbeat, parse_candle_event, registration_request
from app.recommendation import build_hold_recommendation

FIXTURE = Path(__file__).parent / "fixtures" / "candle_example.json"


def test_config() -> Config:
    env = {
        "SERVICE_NAME": "momentum-strategy",
        "APP_VERSION": "1.0.0",
        "KAFKA_USERNAME": "test-key",
        "KAFKA_PASSWORD": "test-secret",
        "ACCOUNT_SECRET_KEY": "test-key",
        "ACCOUNT_ID": "ivanov-ii",
        "ACCOUNT_NAME": "Иванов Иван",
        "GROUP_ID": "group-1",
        "STRATEGY_ID": "hold-ivanov",
        "KAFKA_GROUP_ID": "candles-ivanov",
        "CANDLE_TOPIC": "market.candle.default",
    }
    with patch.dict(os.environ, env, clear=True):
        return Config.load()


class HealthTests(unittest.TestCase):
    """Этап 1: GET /health без авторизации возвращает обязательные поля."""

    def test_health_contract(self) -> None:
        response = health()
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.media_type, "application/json")
        body = json.loads(response.body)
        for field in ("status", "service", "version", "components"):
            self.assertIn(field, body)
        self.assertIn(body["status"], ("UP", "DEGRADED"))
        self.assertIsInstance(body["components"], dict)
        for component in body["components"].values():
            self.assertIn(component["status"], ("UP", "DOWN", "UNKNOWN"))


class RegistrationAndHeartbeatTests(unittest.TestCase):
    """Этап 2: регистрация и heartbeat содержат стабильные идентификаторы."""

    def test_registration_request(self) -> None:
        cfg = test_config()
        event = registration_request(cfg)
        self.assertEqual(event["eventType"], "account.registration.request")
        self.assertEqual(event["schemaVersion"], "1.0")
        self.assertEqual(event["producer"], "momentum-strategy")
        self.assertEqual(event["payload"]["secretKey"], "test-key")  # ключ, не пароль
        self.assertEqual(event["payload"]["accountId"], "ivanov-ii")
        self.assertEqual(event["payload"]["groupId"], "group-1")
        self.assertEqual(event["payload"]["strategyId"], "hold-ivanov")

    def test_heartbeat_mentions_candle_topic(self) -> None:
        cfg = test_config()
        event = heartbeat(cfg, "instance-1", "2026-10-14T07:55:00Z", 3, 3, 51)
        self.assertEqual(event["eventType"], "account.service.heartbeat")
        self.assertEqual(event["payload"]["metadata"]["candleTopics"], ["market.candle.default"])
        self.assertEqual(event["payload"]["processedCandles"], 3)
        self.assertEqual(event["payload"]["lastProcessedSequenceNumber"], 51)


class CandleToRecommendationTests(unittest.TestCase):
    """Этап 3: одна корректная свеча -> ровно одна валидная рекомендация HOLD."""

    def setUp(self) -> None:
        self.cfg = test_config()
        self.raw = FIXTURE.read_text(encoding="utf-8")

    def test_candle_transforms_to_single_hold(self) -> None:
        event = parse_candle_event(self.raw)
        rec = build_hold_recommendation(event, self.cfg, processing_time_ms=7)
        payload = rec["payload"]

        self.assertEqual(rec["eventType"], "strategy.recommendation.created")
        self.assertEqual(rec["schemaVersion"], "1.0")
        self.assertEqual(rec["producer"], "momentum-strategy")
        self.assertTrue(rec["eventId"])
        self.assertNotEqual(rec["eventId"], event.event_id)

        # Связь с исходной свечой
        self.assertEqual(rec["correlationId"], event.correlation_id)
        self.assertEqual(rec["causationId"], event.event_id)
        self.assertEqual(payload["sourceEventId"], event.event_id)
        self.assertEqual(payload["runId"], "run-example")
        self.assertEqual(payload["sequenceNumber"], 51)

        # Идентификаторы студента, учебной группы и стратегии
        self.assertEqual(payload["secretKey"], "test-key")
        self.assertEqual(payload["accountId"], "ivanov-ii")
        self.assertEqual(payload["groupId"], "group-1")
        self.assertEqual(payload["strategyId"], "hold-ivanov")
        self.assertEqual(payload["instrument"], "SBER")
        self.assertTrue(payload["recommendationId"])

        # HOLD-решение и диагностика
        self.assertEqual(payload["signal"], "HOLD")
        self.assertEqual(payload["confidence"], 0)
        self.assertEqual(payload["suggestedQuantity"], 0)
        self.assertEqual(payload["dataQuality"], "OK")
        self.assertTrue(payload["reason"])
        self.assertEqual(payload["processingTimeMs"], 7)
        self.assertEqual(payload["metadata"]["tradingDate"], "2026-04-01")

    def test_invalid_messages_raise_value_error(self) -> None:
        valid = json.loads(self.raw)
        broken = [
            "not json",
            json.dumps({"eventType": "unknown.event", "payload": {}}),
        ]
        for field in ("eventId", "schemaVersion", "payload"):
            bad = json.loads(self.raw)
            del bad[field]
            broken.append(json.dumps(bad))
        bad_candle = json.loads(self.raw)
        del bad_candle["payload"]["close"]
        broken.append(json.dumps(bad_candle))
        bad_price = json.loads(self.raw)
        bad_price["payload"]["close"] = "не число"
        broken.append(json.dumps(bad_price))
        bad_type = json.loads(self.raw)
        bad_type["eventType"] = "market.candle.opened"
        broken.append(json.dumps(bad_type))

        for raw in broken:
            with self.subTest(raw=str(raw)[:60]):
                with self.assertRaises(ValueError):
                    parse_candle_event(raw)
        # Пример из фикстуры при этом остаётся корректным
        self.assertEqual(parse_candle_event(valid).candle["instrument"]["ticker"], "SBER")


if __name__ == "__main__":
    unittest.main()
