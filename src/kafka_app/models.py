"""Модель сообщения, передаваемого через Kafka."""

from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4


@dataclass(frozen=True, slots=True)
class Message:
    """Простое событие заказа для демонстрации сериализации."""

    message_id: str
    sequence: int
    text: str
    created_at: str

    @classmethod
    def create(cls, sequence: int) -> Message:
        """Создать новое сообщение с уникальным ключом Kafka."""

        return cls(
            message_id=str(uuid4()),
            sequence=sequence,
            text=f"Учебное сообщение №{sequence}",
            created_at=datetime.now(UTC).isoformat(),
        )

    def to_dict(self) -> dict[str, Any]:
        """Преобразовать dataclass в JSON-совместимый словарь."""

        return asdict(self)

    @classmethod
    def from_dict(cls, payload: object) -> Message:
        """Проверить и восстановить сообщение из распарсенного JSON."""

        if not isinstance(payload, dict):
            raise ValueError("Сообщение должно быть JSON-объектом")

        required_fields = {"message_id", "sequence", "text", "created_at"}
        missing_fields = required_fields - payload.keys()
        if missing_fields:
            fields = ", ".join(sorted(missing_fields))
            raise ValueError(f"В сообщении отсутствуют поля: {fields}")

        message_id = payload["message_id"]
        sequence = payload["sequence"]
        text = payload["text"]
        created_at = payload["created_at"]

        if not isinstance(message_id, str) or not message_id:
            raise ValueError("Поле message_id должно быть непустой строкой")
        if isinstance(sequence, bool) or not isinstance(sequence, int):
            raise ValueError("Поле sequence должно быть целым числом")
        if not isinstance(text, str):
            raise ValueError("Поле text должно быть строкой")
        if not isinstance(created_at, str):
            raise ValueError("Поле created_at должно быть строкой")

        return cls(
            message_id=message_id,
            sequence=sequence,
            text=text,
            created_at=created_at,
        )
