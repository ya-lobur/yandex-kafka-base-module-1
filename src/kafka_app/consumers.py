"""Асинхронные consumer-ы для одиночного и batch-чтения."""

import asyncio
import logging
from collections import defaultdict

from aiokafka import AIOKafkaConsumer, ConsumerRecord, TopicPartition

from .models import Message
from .serialization import deserialize_message

logger = logging.getLogger(__name__)


class BaseMessageConsumer:
    """Общая бизнес-обработка сообщения для обоих режимов чтения."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        *,
        enable_auto_commit: bool,
        auto_commit_interval_ms: int = 1_000,
        max_poll_records: int | None = None,
        fetch_min_bytes: int = 1,
        fetch_max_wait_ms: int = 500,
    ) -> None:
        self.consumer = AIOKafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id=group_id,
            auto_offset_reset="earliest",
            enable_auto_commit=enable_auto_commit,
            auto_commit_interval_ms=auto_commit_interval_ms,
            max_poll_records=max_poll_records,
            # Брокер ждёт этот объём данных, но не дольше fetch_max_wait_ms.
            fetch_min_bytes=fetch_min_bytes,
            fetch_max_wait_ms=fetch_max_wait_ms,
            # Десериализуем вручную, чтобы ошибка одной записи не остановила
            # весь consumer и попала в лог с topic/partition/offset.
        )

    async def process_message(self, message: Message, *, mode: str) -> None:
        """Выполнить демонстрационную асинхронную обработку."""

        await asyncio.sleep(0)
        logger.info("[%s] Получено сообщение: %s", mode, message)

    async def stop(self) -> None:
        """Корректно закрыть фоновые задачи и соединения aiokafka."""

        await self.consumer.stop()


class SingleMessageConsumer(BaseMessageConsumer):
    """Consumer, читающий и обрабатывающий по одной записи."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
    ) -> None:
        super().__init__(
            bootstrap_servers=bootstrap_servers,
            topic=topic,
            group_id=group_id,
            enable_auto_commit=True,
        )

    async def run(self) -> None:
        """Читать записи до остановки процесса."""

        await self.consumer.start()
        try:
            while True:
                try:
                    record = await self.consumer.getone()
                except Exception:
                    logger.exception("Ошибка чтения single-message consumer")
                    await asyncio.sleep(1)
                    continue

                try:
                    message = deserialize_message(record.value)
                    await self.process_message(message, mode="single")
                except Exception:
                    logger.exception(
                        "Ошибка обработки %s[%s] offset=%s; продолжаем работу",
                        record.topic,
                        record.partition,
                        record.offset,
                    )
        finally:
            await self.stop()


class BatchMessageConsumer(BaseMessageConsumer):
    """Consumer, обрабатывающий пачку и коммитящий её одним вызовом."""

    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        *,
        min_batch_size: int = 10,
        max_batch_size: int = 100,
        fetch_min_bytes: int = 16_384,
        fetch_max_wait_ms: int = 500,
    ) -> None:
        if min_batch_size < 1:
            raise ValueError("min_batch_size должен быть положительным")
        if max_batch_size < min_batch_size:
            raise ValueError("max_batch_size не может быть меньше min_batch_size")

        super().__init__(
            bootstrap_servers=bootstrap_servers,
            topic=topic,
            group_id=group_id,
            enable_auto_commit=False,
            max_poll_records=max_batch_size,
            fetch_min_bytes=fetch_min_bytes,
            fetch_max_wait_ms=fetch_max_wait_ms,
        )
        self.min_batch_size = min_batch_size
        self.max_batch_size = max_batch_size
        self.fetch_min_bytes = fetch_min_bytes
        self.fetch_max_wait_ms = fetch_max_wait_ms

    async def _collect_batch(self) -> dict[TopicPartition, list[ConsumerRecord]]:
        """Накопить записи до минимального размера batch.

        В aiokafka асинхронным эквивалентом poll является getmany(). Один вызов
        может вернуть меньше 10 записей, поэтому приложение накапливает данные
        в памяти до минимального размера пачки.
        """

        records_by_partition: defaultdict[TopicPartition, list[ConsumerRecord]] = defaultdict(list)

        while sum(len(records) for records in records_by_partition.values()) < (self.min_batch_size):
            try:
                fetched_records = await self.consumer.getmany(
                    timeout_ms=1_000,
                    max_records=self.max_batch_size,
                )
            except Exception:
                logger.exception("Ошибка чтения batch consumer")
                await asyncio.sleep(1)
                continue

            for partition, records in fetched_records.items():
                records_by_partition[partition].extend(records)

        return dict(records_by_partition)

    async def _process_batch(
        self,
        records_by_partition: dict[TopicPartition, list[ConsumerRecord]],
    ) -> None:
        """Обработать batch и зафиксировать безопасные offsets одним commit."""

        safe_offsets: dict[TopicPartition, int] = {}
        failed_offsets: dict[TopicPartition, int] = {}
        batch_size = sum(len(records) for records in records_by_partition.values())

        for partition, records in records_by_partition.items():
            if not records:
                continue

            first_failed_offset: int | None = None
            for record in records:
                try:
                    message = deserialize_message(record.value)
                    await self.process_message(message, mode="batch")
                except Exception:
                    logger.exception(
                        "Ошибка обработки batch %s[%s] offset=%s; запись будет доставлена повторно",
                        record.topic,
                        record.partition,
                        record.offset,
                    )
                    if first_failed_offset is None:
                        first_failed_offset = record.offset

            if first_failed_offset is None:
                safe_offsets[partition] = records[-1].offset + 1
            else:
                # Commit указывает следующую позицию чтения. Поэтому offset
                # первой ошибочной записи безопасен: он не перескакивает через
                # неё, а seek ниже возвращает consumer на эту позицию.
                safe_offsets[partition] = first_failed_offset
                failed_offsets[partition] = first_failed_offset

        if not safe_offsets:
            return

        try:
            await self.consumer.commit(safe_offsets)
        except Exception:
            logger.exception("Ошибка ручного commit batch")
            return

        for partition, failed_offset in failed_offsets.items():
            self.consumer.seek(partition, failed_offset)

        logger.info(
            "Обработан batch из %d сообщений; commit offsets=%s",
            batch_size,
            safe_offsets,
        )

    async def run(self) -> None:
        """Читать и обрабатывать пачки до остановки процесса."""

        await self.consumer.start()
        try:
            while True:
                records_by_partition = await self._collect_batch()
                await self._process_batch(records_by_partition)
        finally:
            await self.stop()
