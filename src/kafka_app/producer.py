"""Асинхронный Kafka producer с подтверждением доставки."""

import asyncio
import logging

from aiokafka import AIOKafkaProducer
from aiokafka.structs import RecordMetadata

from .models import Message
from .serialization import MessageSerializationError, serialize_message

logger = logging.getLogger(__name__)


async def _send_with_retries(
    producer: AIOKafkaProducer,
    topic: str,
    message: Message,
    payload: bytes,
    retries: int,
) -> RecordMetadata:
    """Отправить сообщение с ограниченным числом повторных попыток.

    Клиент повторяет большинство ошибок до request_timeout_ms,
    а этот цикл задаёт дополнительную application-level политику повторов.
    Idempotent producer защищает от дублей при повторной отправке неизвестного
    результата предыдущего запроса.
    """

    total_attempts = retries + 1
    key = message.message_id.encode("utf-8")

    for attempt in range(1, total_attempts + 1):
        try:
            return await producer.send_and_wait(topic, key=key, value=payload)
        except Exception as error:
            if attempt == total_attempts:
                raise

            logger.warning(
                "Ошибка отправки message_id=%s, попытка %d/%d: %s",
                message.message_id,
                attempt,
                total_attempts,
                error,
            )
            await asyncio.sleep(0.5 * attempt)

    raise RuntimeError("Цикл повторных отправок завершился неожиданно")


async def run_producer(
    bootstrap_servers: str,
    topic: str,
    message_count: int,
    retries: int,
) -> None:
    """Отправить конечную пачку учебных сообщений и завершить работу."""

    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        # acks=all ждёт подтверждение от всех текущих ISR-реплик.
        acks="all",
        # Идемпотентность предотвращает дубли при повторных Produce-запросах.
        enable_idempotence=True,
        # aiokafka автоматически повторяет retriable-ошибки в течение timeout.
        request_timeout_ms=10_000,
        retry_backoff_ms=500,
    )

    await producer.start()
    try:
        for sequence in range(1, message_count + 1):
            message = Message.create(sequence)

            try:
                payload = serialize_message(message)
            except MessageSerializationError:
                logger.exception(
                    "Ошибка сериализации message_id=%s; сообщение пропущено",
                    message.message_id,
                )
                continue

            try:
                metadata = await _send_with_retries(
                    producer=producer,
                    topic=topic,
                    message=message,
                    payload=payload,
                    retries=retries,
                )
            except Exception:
                logger.exception(
                    "Не удалось отправить message_id=%s после %d повторов",
                    message.message_id,
                    retries,
                )
                continue

            logger.info(
                "Отправлено сообщение=%s в %s[%s] offset=%s",
                message,
                metadata.topic,
                metadata.partition,
                metadata.offset,
            )
    finally:
        # stop() дожидается завершения накопленных отправок и закрывает клиент.
        await producer.stop()
