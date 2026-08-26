"""Typer CLI для запуска producer и consumer-ов."""

import asyncio
from collections.abc import Coroutine
from typing import Any

import typer

from .config import (
    DEFAULT_BATCH_GROUP_ID,
    DEFAULT_BATCH_MAX_SIZE,
    DEFAULT_BATCH_MIN_SIZE,
    DEFAULT_BOOTSTRAP_SERVERS,
    DEFAULT_MESSAGE_COUNT,
    DEFAULT_SINGLE_GROUP_ID,
    DEFAULT_TOPIC,
    configure_logging,
)
from .consumers import BatchMessageConsumer, SingleMessageConsumer
from .producer import run_producer

app = typer.Typer(
    add_completion=True,
    no_args_is_help=True,
    help="Асинхронное учебное приложение для Apache Kafka.",
)


def _run(coroutine: Coroutine[Any, Any, None]) -> None:
    """Запустить async-команду и корректно обработать Ctrl+C."""

    try:
        asyncio.run(coroutine)
    except KeyboardInterrupt:
        typer.echo("Остановка по Ctrl+C")


async def _run_single_consumer(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
) -> None:
    """Создать single consumer внутри работающего event loop."""

    consumer = SingleMessageConsumer(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        group_id=group_id,
    )
    await consumer.run()


async def _run_batch_consumer(
    bootstrap_servers: str,
    topic: str,
    group_id: str,
    min_batch_size: int,
    max_batch_size: int,
) -> None:
    """Создать batch consumer внутри работающего event loop."""

    consumer = BatchMessageConsumer(
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        group_id=group_id,
        min_batch_size=min_batch_size,
        max_batch_size=max_batch_size,
    )
    await consumer.run()


@app.command()
def producer(
    bootstrap_servers: str = typer.Option(
        DEFAULT_BOOTSTRAP_SERVERS,
        envvar="KAFKA_BOOTSTRAP_SERVERS",
        help="Bootstrap-адреса Kafka через запятую.",
    ),
    topic: str = typer.Option(
        DEFAULT_TOPIC,
        envvar="KAFKA_TOPIC",
        help="Топик для публикации сообщений.",
    ),
    message_count: int = typer.Option(
        DEFAULT_MESSAGE_COUNT,
        min=1,
        envvar="PRODUCER_MESSAGE_COUNT",
        help="Количество сообщений в одной отправке.",
    ),
    retries: int = typer.Option(
        5,
        min=0,
        envvar="PRODUCER_RETRIES",
        help="Количество дополнительных application-level попыток.",
    ),
) -> None:
    """Отправить конечную пачку JSON-сообщений в Kafka."""

    configure_logging()
    _run(
        run_producer(
            bootstrap_servers=bootstrap_servers,
            topic=topic,
            message_count=message_count,
            retries=retries,
        )
    )


@app.command("single-consumer")
def single_consumer(
    bootstrap_servers: str = typer.Option(
        DEFAULT_BOOTSTRAP_SERVERS,
        envvar="KAFKA_BOOTSTRAP_SERVERS",
        help="Bootstrap-адреса Kafka через запятую.",
    ),
    topic: str = typer.Option(
        DEFAULT_TOPIC,
        envvar="KAFKA_TOPIC",
        help="Топик для чтения.",
    ),
    group_id: str = typer.Option(
        DEFAULT_SINGLE_GROUP_ID,
        envvar="SINGLE_CONSUMER_GROUP_ID",
        help="Consumer Group для одиночного чтения.",
    ),
) -> None:
    """Читать сообщения по одному с автоматическим commit."""

    configure_logging()
    _run(
        _run_single_consumer(
            bootstrap_servers=bootstrap_servers,
            topic=topic,
            group_id=group_id,
        )
    )


@app.command("batch-consumer")
def batch_consumer(
    bootstrap_servers: str = typer.Option(
        DEFAULT_BOOTSTRAP_SERVERS,
        envvar="KAFKA_BOOTSTRAP_SERVERS",
        help="Bootstrap-адреса Kafka через запятую.",
    ),
    topic: str = typer.Option(
        DEFAULT_TOPIC,
        envvar="KAFKA_TOPIC",
        help="Топик для чтения.",
    ),
    group_id: str = typer.Option(
        DEFAULT_BATCH_GROUP_ID,
        envvar="BATCH_CONSUMER_GROUP_ID",
        help="Consumer Group для batch-чтения.",
    ),
    min_batch_size: int = typer.Option(
        DEFAULT_BATCH_MIN_SIZE,
        min=1,
        envvar="BATCH_MIN_SIZE",
        help="Минимум сообщений перед обработкой batch.",
    ),
    max_batch_size: int = typer.Option(
        DEFAULT_BATCH_MAX_SIZE,
        min=1,
        envvar="BATCH_MAX_SIZE",
        help="Максимум сообщений, извлекаемых одним getmany().",
    ),
) -> None:
    """Читать минимум 10 сообщений и коммитить пачку вручную."""

    if max_batch_size < min_batch_size:
        raise typer.BadParameter(
            "max-batch-size не может быть меньше min-batch-size",
            param_hint="--max-batch-size",
        )

    configure_logging()
    _run(
        _run_batch_consumer(
            bootstrap_servers=bootstrap_servers,
            topic=topic,
            group_id=group_id,
            min_batch_size=min_batch_size,
            max_batch_size=max_batch_size,
        )
    )


def main() -> None:
    """Точка входа консольного скрипта kafka-app."""

    app()


if __name__ == "__main__":
    main()
