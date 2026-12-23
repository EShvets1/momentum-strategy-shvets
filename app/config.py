"""Конфигурация сервиса. Все изменяемые значения приходят из переменных окружения.

Секреты (KAFKA_PASSWORD) хранятся только в локальном .env / среде контейнера,
никогда не в исходном коде и не в Git.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env(name: str, default: str = "") -> str:
    """Читает переменную, убирая пробелы и обрамляющие кавычки из .env."""
    value = os.environ.get(name, default).strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        value = value[1:-1].strip()
    return value


@dataclass(frozen=True)
class Config:
    # HTTP / идентичность сервиса
    service_name: str
    version: str
    port: int

    # Подключение к Kafka
    bootstrap_servers: str
    security_protocol: str
    sasl_mechanism: str
    username: str
    password: str
    auto_offset_reset: str

    # Данные регистрации (стабильные между перезапусками)
    secret_key: str          # это КЛЮЧ пары, не секрет
    account_id: str
    account_name: str
    group_id: str            # учебная группа (не путать с Kafka group.id)
    strategy_id: str
    strategy_name: str
    kafka_group_id: str      # уникальная техническая группа получателей Kafka

    # Топики
    topic_candle: str
    topic_reg_request: str
    topic_reg_result: str
    topic_heartbeat: str
    topic_recommendation: str
    topic_result: str

    # Параметры будущей стратегии (понадобятся на этапе 4)
    sma_fast_period: int
    sma_slow_period: int

    @property
    def kafka_ready(self) -> bool:
        """Достаточно ли настроек, чтобы подключаться к брокеру и регистрироваться."""
        return all((
            self.username, self.password, self.secret_key,
            self.account_id, self.account_name, self.group_id,
            self.strategy_id, self.kafka_group_id, self.topic_candle,
        ))

    @property
    def kafka_common(self) -> dict[str, str | bool]:
        """Общие настройки SASL_SSL / SCRAM-SHA-256 для producer и consumer."""
        return {
            "bootstrap.servers": self.bootstrap_servers,
            "security.protocol": self.security_protocol,
            "sasl.mechanism": self.sasl_mechanism,
            "sasl.username": self.username,
            "sasl.password": self.password,
            "enable.ssl.certificate.verification": True,
            "ssl.endpoint.identification.algorithm": "https",
        }

    @classmethod
    def load(cls) -> "Config":
        return cls(
            service_name=_env("SERVICE_NAME", "momentum-strategy"),
            version=_env("APP_VERSION", "1.0.0"),
            port=int(_env("PORT", "8000")),
            bootstrap_servers=_env("KAFKA_BOOTSTRAP_SERVERS", "omsu.7bits.it:9094"),
            security_protocol=_env("KAFKA_SECURITY_PROTOCOL", "SASL_SSL"),
            sasl_mechanism=_env("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256"),
            username=_env("KAFKA_USERNAME"),
            password=_env("KAFKA_PASSWORD"),
            auto_offset_reset=_env("KAFKA_AUTO_OFFSET_RESET", "earliest"),
            secret_key=_env("ACCOUNT_SECRET_KEY"),
            account_id=_env("ACCOUNT_ID"),
            account_name=_env("ACCOUNT_NAME"),
            group_id=_env("GROUP_ID"),
            strategy_id=_env("STRATEGY_ID"),
            strategy_name=_env("STRATEGY_NAME", "HOLD-заглушка (этап 3)"),
            kafka_group_id=_env("KAFKA_GROUP_ID"),
            topic_candle=_env("CANDLE_TOPIC"),
            topic_reg_request=_env("TOPIC_REG_REQUEST", "account.registration.request"),
            topic_reg_result=_env("TOPIC_REG_RESULT", "account.registration.result"),
            topic_heartbeat=_env("TOPIC_HEARTBEAT", "account.service.heartbeat"),
            topic_recommendation=_env("TOPIC_RECOMMENDATION", "strategy.recommendation.created"),
            topic_result=_env("TOPIC_RESULT", "strategy.recommendation.result"),
            sma_fast_period=int(_env("SMA_FAST_PERIOD", "5")),
            sma_slow_period=int(_env("SMA_SLOW_PERIOD", "20")),
        )
