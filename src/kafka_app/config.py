"""Общие настройки приложения и конфигурация логирования."""

import logging

DEFAULT_BOOTSTRAP_SERVERS = "localhost:19092,localhost:29092,localhost:39092"
DEFAULT_TOPIC = "orders"
DEFAULT_SINGLE_GROUP_ID = "single-message-consumer"
DEFAULT_BATCH_GROUP_ID = "batch-message-consumer"
DEFAULT_MESSAGE_COUNT = 100
DEFAULT_BATCH_MIN_SIZE = 10
DEFAULT_BATCH_MAX_SIZE = 100


def configure_logging() -> None:
    """Настроить единый формат логов для CLI и Docker-контейнеров."""

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
