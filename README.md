# `momentum-strategy` — учебный сервис торговой стратегии

* **Автор:** `<Швец Егор Александрович>`, `<МИБ-401>` 
* **Назначение:** независимый сервис, который подключается к преподавательской платформе через защищённую Kafka, получает закрытые свечи и публикует торговые рекомендации по учебному контракту. Реальные биржевые заявки не отправляются.
* **Проектный документ (этап 1):** [docs/project-description.md](docs/project-description.md)
* **Архитектурные схемы (этап 2):** [docs/architecture.md](docs/architecture.md) — [контекстная](docs/architecture.md#1-контекстная-схема-system-context) и [компонентная](docs/architecture.md#2-крупноузловая-компонентная-схема-component-diagram)
* **План работ (этап 2):** [docs/tasks.md](docs/tasks.md)
* **Сценарии использования и требования (этап 3):** [docs/use-cases.md](docs/use-cases.md)
* **Ссылка на проект в системе управления задачами:** `<вставьте ссылку на GitHub Projects / YuTrack / Jira после создания>`

**Предварительно выбранная стратегия:** *SMA Crossover* — пересечение быстрой (`SMA_FAST_PERIOD=5`) и медленной (`SMA_SLOW_PERIOD=20`) скользящих средних по ценам закрытия, с прогревом и закрытием внутридневной позиции (реализация — этап 4). **На этапах 1–3 сервис отвечает `HOLD`**, проверяя полный цикл обмена с платформой.

## Требования к окружению

- Docker 24+ (сборка и запуск одной командой, IDE не требуется) **или** Python 3.11 + `pip` для локального запуска.
- Свободный порт `8000` (меняется через `PORT`).
- Для работы с платформой: пара «ключ — секрет», `ACCOUNT_ID`, `ACCOUNT_NAME`, `GROUP_ID` и тема свечей от преподавателя.

## Настройка (секреты не хранятся в Git)

```bash
cp .env.example .env
# откройте .env и подставьте свои значения вместо <...>
```

`ACCOUNT_SECRET_KEY` и `KAFKA_USERNAME` — это **ключ** пары; `KAFKA_PASSWORD` — её **секрет** (пароль Kafka). `KAFKA_GROUP_ID` должен быть уникальным для вашего сервиса, иначе свечи будут поделены с другими студентами.

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `SERVICE_NAME` | `momentum-strategy` | Стабильное имя сервиса (`producer`) |
| `APP_VERSION` | `1.0.0` | Версия SemVer для `/health` |
| `PORT` | `8000` | Порт HTTP-сервера |
| `KAFKA_BOOTSTRAP_SERVERS` | `omsu.7bits.it:9094` | Адрес брокера |
| `KAFKA_SECURITY_PROTOCOL` / `KAFKA_SASL_MECHANISM` | `SASL_SSL` / `SCRAM-SHA-256` | Защищённое подключение |
| `KAFKA_USERNAME` / `KAFKA_PASSWORD` | — | Логин (ключ) и пароль (секрет) Kafka |
| `KAFKA_AUTO_OFFSET_RESET` | `earliest` | Позиция чтения для новой группы |
| `ACCOUNT_SECRET_KEY` | — | Ключ пары в поле `secretKey` событий |
| `ACCOUNT_ID`, `ACCOUNT_NAME`, `GROUP_ID` | — | Стабильные ID студента, ФИО и учебной группы |
| `STRATEGY_ID`, `STRATEGY_NAME` | —, `HOLD-заглушка (этап 3)` | Идентификатор и имя стратегии |
| `KAFKA_GROUP_ID` | — | Уникальная техническая группа потребителя Kafka |
| `CANDLE_TOPIC` | — | Тема свечей, согласованная с преподавателем |
| `TOPIC_REG_REQUEST`, `TOPIC_REG_RESULT`, `TOPIC_HEARTBEAT`, `TOPIC_RECOMMENDATION`, `TOPIC_RESULT` | имена из документации | Топики протокола (обычно менять не нужно) |
| `SMA_FAST_PERIOD`, `SMA_SLOW_PERIOD` | `5`, `20` | Параметры будущей стратегии (этап 4) |

## Сборка и запуск без среды разработки

```bash
# Сборка
docker build -t momentum-strategy:1.0.0 .

# Запуск (без .env сервис поднимется и будет отдавать /health с DEGRADED)
docker run --rm -d -p 8000:8000 --env-file .env --name momentum-strategy momentum-strategy:1.0.0

# Проверка состояния (без авторизации)
curl -i http://localhost:8000/health

# Журналы в реальном времени
docker logs -f momentum-strategy

# Корректная остановка (SIGTERM -> lifespan останавливает воркер)
docker stop momentum-strategy
```

Проверка ключей и TLS без регистрации аккаунта (локально):

```bash
python -m app.main --check
```

## Локальный запуск без Docker

```bash
python3 -m venv .venv
source .venv/bin/activate          # Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m app.main
```

## Тесты

```bash
python -m unittest discover -s tests -v
# или внутри образа:
docker run --rm momentum-strategy:1.0.0 python -m unittest discover -s tests -v
```

## Структура проекта

```text
├── app/
│   ├── main.py              # FastAPI, lifespan, GET /health, --check
│   ├── config.py            # конфигурация из переменных окружения
│   ├── messages.py          # общая обертка, валидация свечи, регистрация, heartbeat
│   ├── recommendation.py    # преобразование свечи в рекомендацию HOLD
│   ├── kafka_worker.py      # подключение, регистрация, чтение, публикация, переподключение
│   └── logging_setup.py     # JSON-журналы без секретов
├── docs/                    # проектный документ, схемы, задачи, сценарии
├── tests/
│   ├── test_contract.py     # тесты /health, регистрации и преобразования свечи
│   └── fixtures/candle_example.json  # отдельный тестовый пример сообщения
├── .env.example             # шаблон настроек (без реальных секретов)
├── .gitignore / .dockerignore
├── Dockerfile
└── requirements.txt
```

## Пример ответа `/health`

```json
{
  "status": "UP",
  "service": "momentum-strategy",
  "version": "1.0.0",
  "components": {"messageBroker": {"status": "UP", "details": ""}}
}
```

Если окружение не заполнено или брокер недоступен, HTTP-код остаётся `200`, а `status` принимает значение `DEGRADED` (`messageBroker.status` = `UNKNOWN` или `DOWN`).
