# Диаграмма последовательности: UC-1 «Регистрация сервиса на платформе»

Сценарий описан в [docs/use-cases.md](../use-cases.md#uc-1-регистрация-сервиса-на-платформе).
Исходник в формате Mermaid хранится в Git рядом с проектным документом и читается без специального окружения (рендерится на GitHub).

```mermaid
sequenceDiagram
    autonumber
    actor Operator as Оператор (студент)
    participant Worker as KafkaWorker
    participant Answers as Kafka: ответы регистрации
    participant ReqTopic as Kafka: account.registration.request
    participant Platform as Учебная платформа

    Note over Operator,Platform: Оператор заполнил .env: ключ и секрет пары,<br/>стабильные accountId, accountName, groupId, strategyId, serviceName

    Operator->>Worker: Запуск контейнера (docker run --env-file .env)
    Worker->>Worker: Config.load(): SASL_SSL + SCRAM-SHA-256,<br/>проверка TLS включена, kafka_ready = True
    Worker->>Answers: _make_consumer("answers"):<br/>subscribe(account.registration.result, strategy.recommendation.result)
    Worker->>Answers: _wait_assignment() — ждём назначения разделов ДО запроса
    Answers-->>Worker: разделы назначены

    Worker->>ReqTopic: _publish(): account.registration.request<br/>(secretKey = КЛЮЧ пары, accountId, groupId, strategyId, serviceName)
    Note over Worker,Platform: Секрет пары уходит только в SASL-аутентификацию Kafka,<br/>не в JSON и не в журналы
    ReqTopic-->>Platform: запрос доставлен
    Platform->>Platform: Создать учебную группу, аккаунт и портфель<br/>по умолчанию, если их ещё нет<br/>(повторная регистрация не начисляет капитал)
    Platform->>Answers: account.registration.result (status, reason,<br/>causationId / correlationId / accountId)

    loop answers.poll(0.2), до 45 секунд
        Answers-->>Worker: сообщение из топика ответов
        Worker->>Answers: commit(offset) каждого прочитанного сообщения
        alt Чужой ответ (например managed-... другой аккаунт)
            Worker->>Worker: DEBUG: «Ответ регистрации не совпал» → пропустить
        else Свой ответ со статусом REGISTERED
            Worker->>Worker: status = UP, «Регистрация подтверждена»
            Note over Worker: Переход к UC-2 (подписка на свечи)<br/>и UC-3 (heartbeat ~5 с)
        else Свой ответ, но отказ (status != REGISTERED)
            Worker->>Worker: записать reason, status = DOWN
            Note over Worker: Рекомендации НЕ публикуются,<br/>пауза 30 с и повторная регистрация
        end
    end

    Note over Worker: Нет своего ответа за 45 с / ошибка брокера:<br/>TimeoutError, status = DOWN → UC-4 (переподключение через 5 с)
```

## Соответствие коду

| Шаг диаграммы | Файл и место в коде |
|---|---|
| Загрузка настроек, запуск и остановка воркера | `app/main.py`, `lifespan()`; `app/config.py`, `Config.load()` |
| SASL_SSL / SCRAM-SHA-256, проверка TLS | `app/config.py`, `Config.kafka_common` |
| Сборка `account.registration.request` | `app/messages.py`, `registration_request()` |
| Подписка на ответы **до** отправки запроса | `app/kafka_worker.py`, `_run_loop()` → `answers.subscribe(...)`, `_wait_assignment()` |
| Публикация с подтверждением доставки | `app/kafka_worker.py`, `_publish()` (`produce` + `flush(5.0)`) |
| Ожидание и отбор своего ответа | `app/kafka_worker.py`, `_wait_registration()` |
| Отказ / таймаут / переподключение | `app/kafka_worker.py`, `_wait_registration()`, `_run_loop()` (блок `except`) |

**Почему подписка идёт первой:** `subscribe()` сам по себе ещё не готовность — Kafka должна назначить разделы (`_wait_assignment()`). Если отправить запрос раньше, ответ платформы может прийти до того, как consumer начнёт его читать.

**Почему в цикле есть чужие ответы:** топик `account.registration.result` общий для всех участников, а при `auto.offset.reset=earliest` новая группа consumer прочитывает и накопленную историю (в том числе ответы внутренних `managed-...` аккаунтов платформы). Они подтверждаются и пропускаются, не мешая нашему `REGISTERED`.
