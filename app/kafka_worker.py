"""Kafka-воркер: регистрация, heartbeat, чтение свечей, публикация HOLD.

Устойчив к временной недоступности брокера: при ошибке закрывает клиенты,
выдерживает паузу и переподключается без перезапуска процесса.
"""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from typing import Any

from confluent_kafka import Consumer, Producer

from app.config import Config
from app.messages import heartbeat, parse_candle_event, registration_request, utc_now
from app.recommendation import build_hold_recommendation

logger = logging.getLogger("worker")


class KafkaWorker:
    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.instance_id = str(uuid.uuid4())
        self.started_at = utc_now()
        self.registered = False
        self.processed_candles = 0
        self.published_recommendations = 0
        self.last_sequence: int | None = None
        self._status = "UNKNOWN"
        self._details = "не запущен"
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run_loop, name="kafka-worker", daemon=True)

    # --- Жизненный цикл -------------------------------------------------

    def start(self) -> None:
        if self.cfg.kafka_ready:
            self._thread.start()
        else:
            self._status = "UNKNOWN"
            self._details = "не заданы переменные окружения Kafka"
            logger.warning("Kafka не настроена: сервис работает только с GET /health")

    def stop(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=10)
        logger.info("Остановка сервиса завершена")

    def broker_status(self) -> dict[str, str]:
        return {"status": self._status, "details": self._details}

    # --- Клиенты Kafka --------------------------------------------------

    def _make_producer(self) -> Producer:
        return Producer({**self.cfg.kafka_common, "enable.idempotence": True})

    def _make_consumer(self, suffix: str) -> Consumer:
        return Consumer({
            **self.cfg.kafka_common,
            "group.id": f"{self.cfg.kafka_group_id}.{suffix}",
            "auto.offset.reset": self.cfg.auto_offset_reset,
            "enable.auto.commit": False,
            "allow.auto.create.topics": False,
        })

    def check_connection(self) -> int:
        """Проверка TLS и авторизации без регистрации аккаунта (python -m app.main --check)."""
        topics = self._make_producer().list_topics(timeout=10)
        logger.info("Подключение к Kafka успешно, доступно тем: %d", len(topics.topics))
        return 0

    def _publish(self, producer: Producer, topic: str, event: dict[str, Any], key: str) -> None:
        errors: list[Any] = []

        def on_delivery(err: Any, _msg: Any) -> None:
            if err:
                errors.append(err)

        producer.produce(
            topic=topic,
            key=key.encode("utf-8"),
            value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
            on_delivery=on_delivery,
        )
        producer.flush(5.0)
        if errors:
            raise RuntimeError(f"доставка в {topic} не подтверждена: {errors[0]}")

    def _wait_assignment(self, consumer: Consumer, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        while not consumer.assignment() and not self._stop.is_set():
            if time.monotonic() > deadline:
                raise TimeoutError("не назначены разделы темы")
            consumer.poll(0.2)

    # --- Регистрация ----------------------------------------------------

    def _wait_registration(self, producer: Producer, answers: Consumer) -> bool:
        """Подписка уже активна: отправляем запрос и ждём именно свой ответ."""
        request = registration_request(self.cfg)
        self._publish(producer, self.cfg.topic_reg_request, request, self.cfg.service_name)
        logger.info(
            "Отправлен запрос регистрации",
            extra={"eventId": request["eventId"], "accountId": self.cfg.account_id},
        )

        deadline = time.monotonic() + 45
        while not self._stop.is_set():
            if time.monotonic() > deadline:
                raise TimeoutError("нет ответа регистрации за 45 секунд")
            msg = answers.poll(0.2)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(f"ошибка чтения ответов: {msg.error().name()}")
            answers.commit(message=msg, asynchronous=False)
            try:
                event = json.loads(msg.value())
            except (ValueError, TypeError):
                continue
            if not isinstance(event, dict):
                continue
            payload = event.get("payload") or {}
            if event.get("eventType") == "account.registration.result":
                # Платформа может вернуть ответ с causationId запроса, correlationId
                # цепочки или только с нашим accountId — допускаем любой из признаков.
                linked = (
                    event.get("causationId") == request["eventId"]
                    or event.get("correlationId") == request["correlationId"]
                    or payload.get("accountId") == self.cfg.account_id
                )
                not_foreign = (
                    not payload.get("accountId")
                    or payload.get("accountId") == self.cfg.account_id
                ) and (
                    not payload.get("strategyId")
                    or payload.get("strategyId") == self.cfg.strategy_id
                )
                own = linked and not_foreign
                if not own:
                    logger.info(
                        "Ответ регистрации не совпал с нашим запросом",
                        extra={
                            "eventId": event.get("eventId"),
                            "causationId": event.get("causationId"),
                            "accountId": payload.get("accountId"),
                        },
                    )
                    continue
            else:
                continue
            if payload.get("status") == "REGISTERED":
                logger.info(
                    "Регистрация подтверждена",
                    extra={"eventId": event.get("eventId"), "accountId": self.cfg.account_id},
                )
                return True
            reason = payload.get("reason", "причина не указана")
            self._status = "DOWN"
            self._details = "регистрация отклонена"
            logger.error("Регистрация отклонена: %s", reason)
            return False
        return False

    def _drain_answers(self, answers: Consumer) -> None:
        """Читаем собственные результаты рекомендаций, не мешая потоку свечей."""
        for _ in range(20):
            msg = answers.poll(0)
            if msg is None:
                return
            answers.commit(message=msg, asynchronous=False)
            if msg.error():
                continue
            try:
                event = json.loads(msg.value())
            except (ValueError, TypeError):
                continue
            if not isinstance(event, dict) or event.get("eventType") != "strategy.recommendation.result":
                continue
            payload = event.get("payload") or {}
            if payload.get("accountId") == self.cfg.account_id and payload.get("strategyId") == self.cfg.strategy_id:
                logger.info(
                    "Результат рекомендации",
                    extra={
                        "eventId": event.get("eventId"),
                        "recommendationId": payload.get("recommendationId"),
                        "instrument": payload.get("instrument"),
                        "sequenceNumber": payload.get("sequenceNumber"),
                        "status": (payload.get("accountExecution") or {}).get("status"),
                    },
                )

    # --- Основной цикл --------------------------------------------------

    def _run_loop(self) -> None:
        while not self._stop.is_set():
            producer: Producer | None = None
            answers: Consumer | None = None
            candles: Consumer | None = None
            try:
                producer = self._make_producer()
                # Подписка на ответы активируется ДО отправки запроса регистрации
                answers = self._make_consumer("answers")
                answers.subscribe([self.cfg.topic_reg_result, self.cfg.topic_result])
                self._wait_assignment(answers)

                if not self._wait_registration(producer, answers):
                    self.registered = False
                    self._stop.wait(30)  # при отказе рекомендации не публикуются
                    continue

                self.registered = True
                self._status = "UP"
                self._details = ""

                candles = self._make_consumer("candles")
                candles.subscribe([self.cfg.topic_candle])
                self._wait_assignment(candles)
                logger.info("Подписка на свечи активна", extra={"topic": self.cfg.topic_candle})

                next_heartbeat = 0.0
                while not self._stop.is_set():
                    if time.monotonic() >= next_heartbeat:
                        try:
                            self._publish(
                                producer, self.cfg.topic_heartbeat,
                                heartbeat(
                                    self.cfg, self.instance_id, self.started_at,
                                    self.processed_candles, self.published_recommendations,
                                    self.last_sequence,
                                ),
                                self.cfg.service_name,
                            )
                        except Exception as exc:  # пульс не должен останавливать торговлю
                            logger.warning("Heartbeat не отправлен: %s", type(exc).__name__)
                        next_heartbeat = time.monotonic() + 5.0

                    self._drain_answers(answers)

                    msg = candles.poll(0.2)
                    if msg is None:
                        continue
                    if msg.error():
                        raise RuntimeError(f"ошибка чтения свечей: {msg.error().name()}")

                    started = time.perf_counter_ns()
                    try:
                        event = parse_candle_event(msg.value())
                    except ValueError as exc:
                        logger.warning(
                            "Пропущено некорректное сообщение: %s", exc,
                            extra={"topic": msg.topic(), "partition": msg.partition(), "offset": msg.offset()},
                        )
                        candles.commit(message=msg, asynchronous=False)
                        continue

                    rec = build_hold_recommendation(
                        event, self.cfg, (time.perf_counter_ns() - started) // 1_000_000,
                    )
                    # Публикация ДО подтверждения прочтения свечи
                    self._publish(
                        producer, self.cfg.topic_recommendation, rec,
                        event.candle["instrument"]["ticker"],
                    )
                    candles.commit(message=msg, asynchronous=False)

                    self.processed_candles += 1
                    self.published_recommendations += 1
                    self.last_sequence = event.candle["sequenceNumber"]
                    logger.info(
                        "Свеча обработана: HOLD",
                        extra={
                            "eventId": event.event_id,
                            "correlationId": event.correlation_id,
                            "runId": event.candle["runId"],
                            "ticker": event.candle["instrument"]["ticker"],
                            "sequenceNumber": event.candle["sequenceNumber"],
                            "recommendationId": rec["payload"]["recommendationId"],
                            "processingTimeMs": rec["payload"]["processingTimeMs"],
                        },
                    )

            except Exception as exc:
                self.registered = False
                self._status = "DOWN"
                self._details = type(exc).__name__
                logger.error("Сбой воркера: %s. Повторное подключение через 5 секунд", type(exc).__name__)
            finally:
                if candles is not None:
                    candles.close()
                if answers is not None:
                    answers.close()
                if producer is not None:
                    producer.flush(2)

            if not self._stop.is_set():
                self._stop.wait(5)
