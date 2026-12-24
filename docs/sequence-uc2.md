# Диаграмма последовательности: UC-2 «Обработка свечи и публикация HOLD»

Сценарий описан в [docs/use-cases.md](../use-cases.md#uc-2обработка-закрытой-свечи-и-публикация-рекомендации-hold).
Исходник в формате Mermaid хранится в Git рядом с проектным документом и читается без специального окружения (рендерится на GitHub).

```mermaid
sequenceDiagram
    autonumber
    actor Teacher as Преподаватель
    participant Platform as Учебная платформа
    participant CandleTopic as Kafka: CANDLE_TOPIC
    participant Worker as KafkaWorker
    participant Validator as parse_candle_event
    participant Rec as build_hold_recommendation
    participant RecTopic as Kafka: strategy.recommendation.created
    participant Answers as Kafka: ответы платформы

    Note over Worker,Answers: Предусловие (UC-1): REGISTERED получен,<br/>подписка на свечи активна, heartbeat ~5 с

    Teacher->>Platform: Запустить прогон (тема, интервал, окно ответа)
    Platform->>CandleTopic: Опубликовать market.candle.closed<br/>(eventId, correlationId, runId, ticker, seq, OHLCV)
    Note over Platform: Окно ответа открывается В ЭТОТ МОМЕНТ<br/>и не продлевается временем обработки сервиса
    CandleTopic-->>Worker: poll(0.2) → сообщение свечи

    alt Корректная свеча
        Worker->>Validator: parse_candle_event(msg.value())
        Validator-->>Worker: CandleEvent(event_id, correlation_id, candle)
        Worker->>Rec: build_hold_recommendation(event, cfg, processingTimeMs)
        Rec-->>Worker: 1 событие: HOLD, confidence=0, suggestedQuantity=0<br/>+ sourceEventId / correlationId / causationId / runId / seq
        Worker->>RecTopic: _publish(): produce(key=ticker) + flush(5)
        RecTopic-->>Worker: доставка подтверждена
        Worker->>CandleTopic: commit(offset) — ТОЛЬКО после публикации
        RecTopic-->>Platform: рекомендация до закрытия окна
        Platform->>Answers: strategy.recommendation.result (ACCEPTED)
        Answers-->>Worker: _drain_answers(): логирует результат
    else Битый JSON / нет обязательных полей обертки или свечи
        Worker->>Validator: parse_candle_event(msg.value())
        Validator-->>Worker: ValueError
        Worker->>CandleTopic: commit(offset) без публикации, warning в журнал
    else Публикация не подтверждена (flush оставил сообщение в очереди)
        Worker->>RecTopic: _publish(): RuntimeError
        Worker->>CandleTopic: offset НЕ подтверждается
        Note over Worker: Переход к UC-4: закрыть клиенты,<br/>через 5 с переподключиться и повторить обработку
    end
```

## Соответствие коду

| Шаг диаграммы | Файл и место в коде |
|---|---|
| Подписка и ожидание назначения разделов | `app/kafka_worker.py`, `_run_loop()` → `candles.subscribe(...)`, `_wait_assignment()` |
| Получение сообщения | `app/kafka_worker.py`, `candles.poll(0.2)` |
| Проверка обертки и полей | `app/messages.py`, `parse_candle_event()` |
| Формирование `HOLD` и связей со свечой | `app/recommendation.py`, `build_hold_recommendation()` |
| Публикация с подтверждением | `app/kafka_worker.py`, `_publish()` (`produce` + `flush(5.0)` + проверка `remaining`) |
| Подтверждение прочтения свечи | `app/kafka_worker.py`, `candles.commit(message=msg, asynchronous=False)` |
| Чтение результата платформы | `app/kafka_worker.py`, `_drain_answers()` |
| Журналирование по шагам | `app/logging_setup.py`, `JsonFormatter` (только идентификаторы, без секретов) |

**Ключевой порядок:** сначала `publish` с подтверждением доставки, затем `commit`. Если перевернуть, при сбое между этими шагами свеча была бы отмечена прочитанной без рекомендации.
