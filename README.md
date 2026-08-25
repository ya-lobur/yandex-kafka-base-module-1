# Практическая работа 2: producer и два consumer в Apache Kafka

Учебный проект на Python для [практической работы](module_1_task.md) первого модуля курса по Kafka.

Приложение демонстрирует:

- один producer с JSON-сериализацией сообщений;
- `SingleMessageConsumer` с автоматическим commit;
- `BatchMessageConsumer` с ручным commit после пачки минимум из 10 сообщений;
- две независимые Consumer Group, которые читают один и тот же топик;
- доставку producer с `acks=all`, idempotence и повторными попытками;
- масштабирование consumer-ов в Docker Compose.

Автотесты в проект не добавлены.

## Структура проекта

```text
.
├── Dockerfile
├── docker-compose.yml
├── topic.txt
├── pyproject.toml
├── uv.lock
├── .pre-commit-config.yaml
└── src/
    └── kafka_app/
        ├── cli.py
        ├── config.py
        ├── consumers.py
        ├── models.py
        ├── producer.py
        └── serialization.py
```

CLI построен на Typer. Основные команды:

```bash
uv run kafka-app --help
uv run kafka-app producer --help
uv run kafka-app single-consumer --help
uv run kafka-app batch-consumer --help
```

## Требования

- Docker и Docker Compose v2;
- `uv`;
- свободные порты `8080`, `19092`, `29092`, `39092`.

Все Python-зависимости и Python-команды запускаются через `uv`. Отдельно вызывать `pip` или системный интерпретатор
Python не требуется.

## Установка зависимостей

```bash
uv sync
```

Проверка качества кода:

```bash
uv run ruff check .
uv run ruff format --check .
```

Установка git hook-ов:

```bash
uv run pre-commit install
uv run pre-commit run --all-files
```

## Kafka-кластер

[Compose-файл](docker-compose.yml) основан на конфигурации из практической работы 1 курса.

В проекте сохранены три KRaft-брокера, Kafka UI, listeners, healthcheck-и и именованные volumes. К ним добавлены
producer и consumer-сервисы приложения.

Запустить только Kafka и UI:

```bash
docker compose up -d kafka-1 kafka-2 kafka-3 kafka-ui
docker compose ps
```

Дождитесь состояния `healthy` у всех трёх Kafka-брокеров.

Kafka UI доступен по адресу <http://localhost:8080>.

Адреса Kafka:

```text
Из host-машины: localhost:19092,localhost:29092,localhost:39092
Из Compose-сети: kafka-1:9092,kafka-2:9092,kafka-3:9092
```

## Топик

Топик `orders` создаётся отдельно, чтобы явно выполнить требования задания:

- 3 партиции;
- 2 реплики;
- `min.insync.replicas=2`.

Выполните команды из [topic.txt](topic.txt):

```bash
docker compose exec kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --create \
  --if-not-exists \
  --topic orders \
  --partitions 3 \
  --replication-factor 2 \
  --config min.insync.replicas=2

docker compose exec kafka-1 kafka-topics \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --topic orders
```

В выводе `--describe` проверьте `PartitionCount: 3`,
`ReplicationFactor: 2`, две реплики для каждой партиции и две ISR-реплики после синхронизации кластера.

В Compose отключено автоматическое создание топиков, поэтому producer не создаст случайный топик с настройками брокера,
если `orders` ещё не создан.

## Запуск приложения в Docker

Сначала соберите образ и запустите consumer-ы двумя репликами каждого типа:

```bash
docker compose up -d --build \
  --scale single-consumer=2 \
  --scale batch-consumer=2 \
  single-consumer batch-consumer
```

В Compose также указано `deploy.replicas: 2`. Флаг `--scale` делает количество реплик явным и одинаково работает в
локальном Docker Compose.

Проверьте контейнеры:

```bash
docker compose ps --all
```

После запуска consumer-ов отправьте 100 сообщений одним producer-контейнером:

```bash
docker compose run --build --rm producer
```

Повторный запуск producer отправит ещё одну пачку сообщений:

```bash
docker compose run --rm producer
```

### Логи

```bash
docker compose logs -f single-consumer
docker compose logs -f batch-consumer
docker compose logs producer
```

В логах producer будут видны topic, partition и offset отправленного сообщения. В логах batch consumer будет строка с
размером обработанной пачки и одним набором commit offsets.

### Проверка Consumer Groups

```bash
docker compose exec kafka-1 kafka-consumer-groups \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --group single-message-consumer

docker compose exec kafka-1 kafka-consumer-groups \
  --bootstrap-server kafka-1:9092 \
  --describe \
  --group batch-message-consumer
```

Группы должны существовать независимо и читать одни и те же сообщения. Две реплики внутри каждой группы делят между
собой партиции топика.

## Запуск локально через uv

После запуска Kafka и создания `orders` команды можно запускать без Docker. Для этого используются внешние advertised
listeners:

```bash
uv run kafka-app single-consumer
uv run kafka-app batch-consumer
uv run kafka-app producer --message-count 100
```

Consumer-ы работают до `Ctrl+C`. Producer отправляет конечную пачку и завершается.

Параметры можно переопределить через CLI или environment variables:

| Параметр                | CLI                   | Переменная окружения       | По умолчанию                                      |
|-------------------------|-----------------------|----------------------------|---------------------------------------------------|
| Kafka bootstrap servers | `--bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS`  | `localhost:19092,localhost:29092,localhost:39092` |
| Topic                   | `--topic`             | `KAFKA_TOPIC`              | `orders`                                          |
| Producer message count  | `--message-count`     | `PRODUCER_MESSAGE_COUNT`   | `100`                                             |
| Producer retries        | `--retries`           | `PRODUCER_RETRIES`         | `5`                                               |
| Single group            | `--group-id`          | `SINGLE_CONSUMER_GROUP_ID` | `single-message-consumer`                         |
| Batch group             | `--group-id`          | `BATCH_CONSUMER_GROUP_ID`  | `batch-message-consumer`                          |
| Minimum batch size      | `--min-batch-size`    | `BATCH_MIN_SIZE`           | `10`                                              |
| Maximum batch size      | `--max-batch-size`    | `BATCH_MAX_SIZE`           | `100`                                             |

Например:

```bash
uv run kafka-app producer --message-count 25 --retries 3
uv run kafka-app batch-consumer --min-batch-size 10 --max-batch-size 50
```

## Как выполнены требования задания

### Producer

`AIOKafkaProducer` отправляет JSON payload и использует `message_id` как key. Настройка `acks="all"` требует
подтверждения от всех текущих ISR-реплик.
`enable_idempotence=True` защищает от дублирования записи при повторной попытке отправки.

У `aiokafka` нет отдельного параметра конструктора `retries`, как у Java клиента. Библиотека сама повторяет
retriable-ошибки до
`request_timeout_ms`. Дополнительно приложение выполняет пять application-level попыток через `send_and_wait`; это
значение можно изменить через `--retries`.

### SingleMessageConsumer

Consumer использует уникальную группу `single-message-consumer`, читает через
`getone()` и работает с `enable_auto_commit=True`. Ошибки Kafka, десериализации и обработки записываются в лог, после
чего цикл продолжается.

### BatchMessageConsumer

Consumer использует другую группу `batch-message-consumer`, читает через
`getmany()` и собирает минимум 10 сообщений. Настройки `fetch_min_bytes` и
`fetch_max_wait_ms` помогают брокеру формировать fetch-ответ пачками.

Автоматический commit отключён. После обработки записей по партициям вызывается один ручной `commit()` с offsets
следующих сообщений. Если запись не обработана, offset не перескакивает через неё, а consumer возвращается к ней через
`seek()`. Поэтому повторная обработка возможна и является ожидаемой частью гарантии At Least Once.

## Очистка

Остановить контейнеры, сохранив данные Kafka:

```bash
docker compose down
```

Удалить контейнеры и все Kafka volumes:

```bash
docker compose down -v
```

Команда `down -v` удаляет сохранённые сообщения и offsets учебного кластера.

