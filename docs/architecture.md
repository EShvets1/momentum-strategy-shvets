# Архитектурные схемы (этап 2)

Исходники в Git рядом с [проектным документом](project-description.md). Диаграммы в формате Mermaid читаются на GitHub и в любом Markdown-просмотрщике без специального окружения.

## 1. Контекстная схема (System Context)

Показывает сервис, преподавательскую платформу, пользователей и внешние системы, а также назначение и направление каждого взаимодействия.

```mermaid
flowchart TB
    Student["Разработчик / Оператор (Студент)"]
    Teacher["Владелец платформы (Преподаватель)"]
    Market["Внешний поставщик рыночных данных"]

    subgraph External["Внешняя инфраструктура"]
        Platform["Преподавательская платформа<br/>прогоны, портфели, консенсус"]
        Kafka[("Брокер Kafka<br/>omsu.7bits.it:9094<br/>SASL_SSL / SCRAM-SHA-256")]
    end

    Service["Сервис торговой стратегии<br/>momentum-strategy (Python / FastAPI)"]

    Teacher -- "Выдаёт пару ключ-секрет, тему свечей;<br/>запускает replay и управляет портфелями" --> Platform
    Market -- "Исторические и текущие свечи" --> Platform
    Student -- "Задаёт .env, запускает Docker,<br/>проверяет GET /health и логи" --> Service

    Service -- "1. account.registration.request" --> Kafka
    Service -- "2. account.service.heartbeat (~5 с)" --> Kafka
    Service -- "3. strategy.recommendation.created<br/>(ровно 1 на свечу)" --> Kafka
    Kafka -- "4. account.registration.result<br/>5. market.candle.closed (CANDLE_TOPIC)<br/>6. strategy.recommendation.result" --> Service
    Platform <-->|"Публикует свечи и ответы;<br/>читает регистрацию, heartbeat и рекомендации"| Kafka
```

**Почему именно так:** сервис не обращается к платформе напрямую по HTTP и не знает её внутреннего адреса. Единственная точка интеграции — защищённый брокер Kafka; это публикация с независимыми потребителями, поэтому остановка одного студенческого сервиса не блокирует остальные.

## 2. Крупноузловая компонентная схема (Component Diagram)

Показаны только компоненты самого сервиса, их зоны ответственности и основные потоки данных.

```mermaid
flowchart TB
    subgraph Outside["Внешняя среда"]
        Broker[("Kafka<br/>omsu.7bits.it:9094")]
        Operator["Оператор / мониторинг"]
    end

    subgraph App["Контейнер momentum-strategy"]
        Api["FastAPI / app/main.py<br/>GET /health без авторизации<br/>запуск и остановка воркера"]
        Cfg["Config / app/config.py<br/>переменные окружения"]
        Worker["KafkaWorker / app/kafka_worker.py<br/>SASL_SSL, регистрация, heartbeat,<br/>poll свечей, publish до commit, переподключение"]
        Msg["Messages / app/messages.py<br/>общая обертка, schemaVersion 1.0,<br/>валидация market.candle.closed"]
        Rec["Recommendation / app/recommendation.py<br/>сборка ответа HOLD + связь со свечой"]
        Log["JsonFormatter / app/logging_setup.py<br/>журналы без секретов"]
    end

    Operator -- "HTTP GET /health" --> Api
    Api -- "читает статус" --> Worker
    Api -- "загружает настройки" --> Cfg
    Worker -- "читает настройки" --> Cfg
    Worker <-->|"свечи, регистрация, heartbeat,<br/>рекомендации, результаты"| Broker
    Worker -- "проверяет входящее событие" --> Msg
    Worker -- "передаёт валидную свечу" --> Rec
    Rec -- "собирает конверт" --> Msg
    Worker -- "пишет идентификаторы событий" --> Log
```

**Поток данных (нормальный ход):**
1. `KafkaWorker` подписывается на `account.registration.result` и `strategy.recommendation.result`, ждёт назначения разделов, отправляет `account.registration.request`.
2. Получив свой `REGISTERED`, подписывается на `CANDLE_TOPIC` и начинает слать heartbeat раз в 5 секунд.
3. Для каждого `market.candle.closed` вызывает `parse_candle_event()`; при ошибке логирует предупреждение и подтверждает смещение (offset) без публикации.
4. `build_hold_recommendation()` формирует ровно одно событие; воркер публикует его с `flush()` и **только после этого** делает `commit` исходной свечи.
5. При сбое соединения воркер закрывает клиенты, выставляет `messageBroker: DOWN` и через 5 секунд повторяет цикл с регистрации; HTTP-процесс продолжает отвечать на `/health`.

**Границы состояний:** все идентификаторы и счётчики живут в памяти процесса (этапы 1–3). Устойчивое хранение свечей, рекомендаций и окна индикатора появится на этапе 5 с PostgreSQL.
