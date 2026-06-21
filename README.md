# MailService

MailService — фоновый микросервис для отправки email по событиям из Kafka. Является частью экосистемы **PomodoroTime**: API публикует задачи на почту, MailService читает топик и доставляет письма через SMTP.

HTTP-интерфейса нет — сервис работает только как Kafka consumer.

## Цель проекта

- Вынести отправку email из PomodoroTime в отдельный сервис.
- Обрабатывать асинхронные уведомления через очередь сообщений.
- Показать простую слоистую архитектуру: domain → application → infrastructure.

## Технологический стек

- Python 3.13
- Kafka + aiokafka (consumer)
- Pydantic / pydantic-settings (контракт сообщений и конфигурация)
- smtplib + SMTPS (отправка через Yandex и другие SMTP-серверы)
- Poetry (управление зависимостями)
- Docker / Docker Compose
- pytest + pytest-asyncio (тесты)

## Архитектура

Поток обработки:

`Kafka (topic mail.send) → consumer → EmailApplicationService → MailClient → SMTP`

```
Топик mail.send
    → consumer._handle_message()
    → EmailApplicationService.handle_payload()
    → IncomingMailEnvelope.from_payload()  (валидация)
    → MailClient.send_email()
    → SMTP (SMTPS, порт 465)
```

Основные директории:

| Путь | Назначение |
|------|------------|
| `mailservice/domain/messages.py` | Контракт JSON-сообщений (Pydantic) |
| `mailservice/application/email_service.py` | Бизнес-логика: валидация и маршрутизация по типу письма |
| `mailservice/infrastructure/messaging/consumer.py` | aiokafka consumer |
| `mailservice/infrastructure/smtp/client.py` | SMTP-клиент (SMTPS) |
| `mailservice/config/settings.py` | Настройки из `.env` / `.env.example` |
| `main.py` | Точка входа |
| `tests/` | Unit-тесты |

## Контракт сообщений

Сообщения публикуются в Kafka как JSON (value). PomodoroTime также передаёт `correlation_id` в Kafka headers.

Поддерживаются два типа:

### Welcome email

Отправляется PomodoroTime при первой регистрации через Yandex OAuth (если у профиля есть email).

```json
{
  "type": "welcome_email",
  "to": "user@example.com",
  "correlation_id": "uuid-optional"
}
```

Тема и текст задаются в коде: `Welcome email` / `Welcome to PomodoroTime`.

### Plain email

Универсальное plain-text письмо с произвольной темой и телом.

```json
{
  "type": "email",
  "to": "user@example.com",
  "subject": "Заголовок",
  "text": "Текст письма",
  "correlation_id": "uuid-optional"
}
```

### Топология Kafka

Настройки **должны совпадать** с PomodoroTime:

| Переменная | Значение по умолчанию |
|------------|----------------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `MAIL_TOPIC` | `mail.send` |
| `KAFKA_CONSUMER_GROUP_ID` | `mailservice-consumer` |

Consumer подписывается на топик `MAIL_TOPIC` в consumer group `KAFKA_CONSUMER_GROUP_ID`. Топик создаётся автоматически при первой публикации из PomodoroTime (или вручную через `kafka-topics.sh`).

### Поведение при ошибках

Consumer использует `enable_auto_commit=False` и коммитит offset вручную:

| Ситуация | Действие |
|----------|----------|
| Невалидный JSON или неизвестный `type` | commit offset (пропуск «ядовитого» сообщения) |
| Ошибка SMTP (временная) | offset **не** коммитится — сообщение будет повторно доставлено |
| `EMAIL_ENABLED=false` | сообщение обрабатывается, SMTP не вызывается, offset коммитится |
| SMTP не настроен | `EmailDeliveryError`, offset не коммитится (retry) |

`correlation_id` извлекается из Kafka headers (`correlation_id`) или из поля JSON payload.

---

## Связь с PomodoroTime

```
PomodoroTime API
    → NotificationService / MailPublisher
    → Kafka (топик mail.send)
    → MailService consumer
    → SMTP
```

PomodoroTime **не содержит** SMTP-настроек — только публикует задачи в Kafka.

> Совместный запуск обоих сервисов описан в [`../PomodoroTime/README-WORKSPACE.md`](../PomodoroTime/README-WORKSPACE.md).

---

## Установка и запуск

### Предварительные требования

- Python 3.13
- [Poetry](https://python-poetry.org/)
- Kafka (локально или через `PomodoroTime/docker-compose.yml`)
- SMTP-аккаунт (например, Yandex с паролем приложения «Почта»)

### 1) Установка зависимостей

```powershell
cd MailServiceGlobal
poetry install
```

### 2) Настройка окружения

```powershell
copy .env.example .env
```

Заполните `.env`:

```env
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
MAIL_TOPIC=mail.send
KAFKA_CONSUMER_GROUP_ID=mailservice-consumer

EMAIL_ENABLED=true
SMTP_FROM_EMAIL=ваш@yandex.ru
SMTP_HOST=smtp.yandex.ru
SMTP_PORT=465
SMTP_PASSWORD=пароль_приложения

LOG_LEVEL=INFO
```

### 3) Kafka

Kafka поднимается из compose PomodoroTime:

```powershell
cd ..\Pomodoro\PomodoroTime
docker compose up -d kafka
```

Broker доступен на `localhost:9092`. Management UI не требуется — достаточно CLI или публикации из PomodoroTime.

> **Важно:** нужен **один** экземпляр Kafka на машине. Используйте Kafka из `PomodoroTime/docker-compose.yml`; сервис `rabbitmq` в MailService compose закомментирован (legacy).

Проверка, что брокер жив:

```powershell
docker exec pomodoro-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

### 4) Запуск consumer

```powershell
cd MailServiceGlobal
poetry run python main.py
```

или:

```powershell
poetry run mailservice
```

Ожидаемый лог:

```
Starting MailService consumer
Connecting to Kafka at localhost:9092 topic=mail.send group_id=mailservice-consumer
Waiting for mail messages on topic=mail.send
```

---

## Docker Compose

```powershell
docker compose up -d
```

| Сервис | Назначение | Порт |
|--------|------------|------|
| `mailservice` | Kafka consumer | — |

Kafka **не** включён в этот compose — он запускается в `PomodoroTime/docker-compose.yml`. Контейнер MailService подключается к брокеру через `host.docker.internal:9092` (см. `extra_hosts` в `docker-compose.yml`).

Для dev рекомендуется поднимать Kafka из compose PomodoroTime, а MailService запускать локально через Poetry — так проще отлаживать оба сервиса вместе.

---

## Тестирование

### Unit-тесты

```powershell
poetry run pytest tests -v
```

### Ручная проверка через kafka-console-producer

При запущенном Kafka (`pomodoro-kafka`):

```powershell
docker exec -it pomodoro-kafka /opt/kafka/bin/kafka-console-producer.sh `
  --bootstrap-server localhost:9092 `
  --topic mail.send
```

Введите JSON и нажмите Enter:

```json
{"type": "welcome_email", "to": "ваш@email.com", "correlation_id": "test-1"}
```

В логах MailService: `Email sent successfully` и `Offset committed`.

С headers (как PomodoroTime):

```powershell
# Публикация с correlation_id в headers — через PomodoroTime API или скрипт на aiokafka
```

### Проверка через PomodoroTime

1. Запустите Kafka, MailService и PomodoroTime (см. `README-WORKSPACE.md`)
2. Зарегистрируйтесь через Yandex OAuth **новым** аккаунтом с email
3. Лог PomodoroTime: `Published mail message type=welcome_email`
4. Лог MailService: `Email sent successfully`

---

## Переменные окружения

| Переменная | Обязательная | По умолчанию | Описание |
|------------|--------------|--------------|----------|
| `KAFKA_BOOTSTRAP_SERVERS` | нет | `localhost:9092` | Адреса Kafka broker |
| `MAIL_TOPIC` | нет | `mail.send` | Топик с задачами на почту |
| `KAFKA_CONSUMER_GROUP_ID` | нет | `mailservice-consumer` | Consumer group |
| `EMAIL_ENABLED` | нет | `true` | `false` — consumer работает, SMTP не вызывается |
| `SMTP_FROM_EMAIL` | да* | — | Адрес отправителя |
| `SMTP_HOST` | нет | `smtp.yandex.ru` | SMTP-сервер |
| `SMTP_PORT` | нет | `465` | Порт (SMTPS) |
| `SMTP_PASSWORD` | да* | — | Пароль приложения |
| `LOG_LEVEL` | нет | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |

\* Обязательны для реальной отправки писем.

### Legacy (RabbitMQ)

Ранее использовались `RABBITMQ_URL`, `MAIL_EXCHANGE`, `MAIL_QUEUE`, `MAIL_ROUTING_KEY`. Они удалены из настроек; см. комментарии в `.env.example`.

---

## Частые проблемы

| Проблема | Решение |
|----------|---------|
| `KafkaConnectionError` | Запустите Kafka: `docker compose up -d kafka` в PomodoroTime |
| Порт `9092` занят | Один брокер Kafka; остановите лишний compose/контейнер |
| `SMTP authentication failed` | Проверьте `SMTP_FROM_EMAIL`, пароль приложения «Почта» в Yandex ID, доступ IMAP/SMTP в настройках почты |
| Письмо не уходит | `EMAIL_ENABLED=true`, SMTP заполнен, consumer запущен и подключён к топику |
| Сообщения не приходят | Совпадают ли `KAFKA_BOOTSTRAP_SERVERS` и `MAIL_TOPIC` с PomodoroTime |
| PomodoroTime не публикует | `MAIL_NOTIFICATIONS_ENABLED=true` в `.env` PomodoroTime |
| Docker MailService не видит Kafka | Убедитесь, что Kafka на хосте слушает `localhost:9092` и `host.docker.internal` доступен |

---

## Лицензия

MIT
