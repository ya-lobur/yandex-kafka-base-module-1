"""JSON-сериализация и десериализация сообщений Kafka."""

import json

from .models import Message


class MessageSerializationError(ValueError):
    """Ошибка преобразования модели сообщения в bytes."""


class MessageDeserializationError(ValueError):
    """Ошибка восстановления модели сообщения из bytes."""


def serialize_message(message: Message) -> bytes:
    """Сериализовать сообщение в компактный UTF-8 JSON."""

    try:
        return json.dumps(
            message.to_dict(),
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeError) as error:
        raise MessageSerializationError(f"Не удалось сериализовать сообщение {message!r}: {error}") from error


def deserialize_message(payload: bytes) -> Message:
    """Десериализовать UTF-8 JSON и проверить обязательные поля."""

    try:
        decoded_payload = payload.decode("utf-8")
        parsed_payload = json.loads(decoded_payload)
        return Message.from_dict(parsed_payload)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as error:
        raise MessageDeserializationError(f"Не удалось десериализовать payload: {error}") from error
