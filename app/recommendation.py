"""Преобразование одной свечи в рекомендацию (этап 3: всегда HOLD).

Позже, на этапе 4, функция decision() заменится расчётом стратегии,
а сборка конверта и связь с исходным событием останутся прежними.
"""

from __future__ import annotations

import uuid
from typing import Any

from app.messages import CandleEvent, envelope


def build_hold_recommendation(
    event: CandleEvent,
    cfg: Any,
    processing_time_ms: int = 0,
) -> dict[str, Any]:
    """Формирует ровно одно событие strategy.recommendation.created для свечи."""
    candle = event.candle
    payload = {
        "recommendationId": str(uuid.uuid4()),
        "sourceEventId": event.event_id,
        "correlationId": event.correlation_id,
        "runId": candle["runId"],
        "secretKey": cfg.secret_key,
        "strategyId": cfg.strategy_id,
        "accountId": cfg.account_id,
        "groupId": cfg.group_id,          # учебная группа из регистрации, не "market"
        "instrument": candle["instrument"]["ticker"],
        "sequenceNumber": candle["sequenceNumber"],
        "signal": "HOLD",
        "confidence": 0,
        "suggestedQuantity": 0,
        "dataQuality": "OK",
        "reason": "Этап 3: сквозная проверка обработки свечи; торговая стратегия ещё не подключена",
        "processingTimeMs": max(0, int(processing_time_ms)),
        "metadata": {
            "tradingDate": candle.get("tradingDate", ""),
            "sessionPhase": candle.get("sessionPhase", "UNKNOWN"),
        },
    }
    return envelope(
        event_type="strategy.recommendation.created",
        producer=cfg.service_name,
        payload=payload,
        correlation_id=event.correlation_id,
        causation_id=event.event_id,
    )
