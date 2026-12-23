"""Схемы сообщений платформы: общая обертка и проверка входящей свечи.

Каждое событие = общая обертка (eventId, eventType, schemaVersion, occurredAt,
correlationId, causationId, producer) + объект payload.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

SCHEMA_VERSION = "1.0"
ENVELOPE_FIELDS = (
    "eventId", "eventType", "schemaVersion", "occurredAt",
    "correlationId", "producer", "payload",
)
CANDLE_FIELDS = (
    "runId", "instrument", "sequenceNumber", "candleTime",
    "open", "high", "low", "close", "volume", "timeframe",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def envelope(
    event_type: str,
    producer: str,
    payload: dict[str, Any],
    correlation_id: str | None = None,
    causation_id: str | None = None,
) -> dict[str, Any]:
    """Собирает общую обертку; correlationId по умолчанию = собственный eventId."""
    event_id = str(uuid.uuid4())
    return {
        "eventId": event_id,
        "eventType": event_type,
        "schemaVersion": SCHEMA_VERSION,
        "occurredAt": utc_now(),
        "correlationId": correlation_id or event_id,
        "causationId": causation_id,
        "producer": producer,
        "payload": payload,
    }


@dataclass(frozen=True)
class CandleEvent:
    """Проверенное событие market.candle.closed."""

    event_id: str
    correlation_id: str
    candle: dict[str, Any]


def parse_candle_event(raw: bytes | str | dict[str, Any]) -> CandleEvent:
    """Проверяет общую структуру и обязательные поля свечи до начала обработки.

    При любой ошибке бросает ValueError с понятным текстом — получатель при этом
    не падает, а пропускает плохое сообщение.
    """
    try:
        event = json.loads(raw) if isinstance(raw, (bytes, str)) else raw
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"некорректный JSON: {exc}") from exc

    if not isinstance(event, dict):
        raise ValueError("тело сообщения должно быть JSON-объектом")

    missing = [key for key in ENVELOPE_FIELDS if key not in event or event[key] is None]
    if missing:
        raise ValueError(f"в обертке отсутствуют поля: {', '.join(missing)}")

    if event["eventType"] != "market.candle.closed":
        raise ValueError(f"неожиданный eventType: {event['eventType']}")
    if event["schemaVersion"] != SCHEMA_VERSION:
        raise ValueError(f"неподдерживаемая schemaVersion: {event['schemaVersion']}")
    for key in ("eventId", "correlationId", "producer", "occurredAt"):
        if not isinstance(event[key], str) or not event[key]:
            raise ValueError(f"поле обертки {key} должно быть непустой строкой")

    candle = event["payload"]
    if not isinstance(candle, dict):
        raise ValueError("payload должен быть JSON-объектом")

    missing = [key for key in CANDLE_FIELDS if key not in candle or candle[key] is None]
    if missing:
        raise ValueError(f"в свече отсутствуют поля: {', '.join(missing)}")

    instrument = candle["instrument"]
    if not isinstance(instrument, dict) or not isinstance(instrument.get("ticker"), str) or not instrument["ticker"]:
        raise ValueError("поле instrument.ticker должно быть непустой строкой")
    if not isinstance(candle["runId"], str) or not candle["runId"]:
        raise ValueError("поле runId должно быть непустой строкой")
    if isinstance(candle["sequenceNumber"], bool) or not isinstance(candle["sequenceNumber"], int):
        raise ValueError("поле sequenceNumber должно быть целым числом")
    if not isinstance(candle["candleTime"], str) or not candle["candleTime"]:
        raise ValueError("поле candleTime должно быть непустой строкой")

    for price_field in ("open", "high", "low", "close"):
        try:
            price = Decimal(str(candle[price_field]))
        except (InvalidOperation, ValueError) as exc:
            raise ValueError(f"поле {price_field} не является десятичным числом") from exc
        if price <= 0:
            raise ValueError(f"поле {price_field} должно быть больше нуля")
    if isinstance(candle["volume"], bool) or not isinstance(candle["volume"], int):
        raise ValueError("поле volume должно быть целым числом")

    return CandleEvent(
        event_id=event["eventId"],
        correlation_id=event["correlationId"],
        candle=candle,
    )


def registration_request(cfg: Any) -> dict[str, Any]:
    """Запрос регистрации: secretKey содержит КЛЮЧ пары (не секрет!)."""
    payload = {
        "secretKey": cfg.secret_key,
        "accountId": cfg.account_id,
        "accountName": cfg.account_name,
        "groupId": cfg.group_id,
        "strategyId": cfg.strategy_id,
        "strategyName": cfg.strategy_name,
        "serviceName": cfg.service_name,
        "description": "Учебный сервис торговой стратегии (этапы 1-3).",
    }
    return envelope("account.registration.request", cfg.service_name, payload)


def heartbeat(
    cfg: Any,
    instance_id: str,
    started_at: str,
    processed_candles: int,
    published_recommendations: int,
    last_sequence: int | None,
) -> dict[str, Any]:
    """Сигнал состояния раз в ~5 секунд с привязкой к свечному топику."""
    payload = {
        "secretKey": cfg.secret_key,
        "accountId": cfg.account_id,
        "groupId": cfg.group_id,
        "strategyId": cfg.strategy_id,
        "serviceName": cfg.service_name,
        "instanceId": instance_id,
        "status": "UP",
        "startedAt": started_at,
        "sentAt": utc_now(),
        "processedCandles": processed_candles,
        "publishedRecommendations": published_recommendations,
        "lastProcessedSequenceNumber": last_sequence,
        "metadata": {
            "appVersion": cfg.version,
            "candleTopics": [cfg.topic_candle],
        },
    }
    return envelope("account.service.heartbeat", cfg.service_name, payload)
