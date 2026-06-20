# MailService

MailService — фоновый микросервис для отправки email по событиям из RabbitMQ. Является частью экосистемы **PomodoroTime**: API публикует задачи на почту, MailService читает очередь и доставляет письма через SMTP.

HTTP-интерфейса нет — сервис работает только как RabbitMQ consumer.

## Цель проекта

- Вынести отправку email из PomodoroTime в отдельный сервис.
- Обрабатывать асинхронные уведомления через очередь сообщений.
- Показать простую слоистую архитектуру: domain → application → infrastructure.

## Технологический стек

- Python 3.13
- RabbitMQ + aio-pika (consumer)
- Pydantic / pydantic-settings (контракт сообщений и конфигурация)
- smtplib + SMTPS (отправка через Yandex и другие SMTP-серверы)
- Poetry (управление зависимостями)
- Docker / Docker Compose
- pytest + pytest-asyncio (тесты)

## Архитектура

Поток обработки:

`RabbitMQ → consumer → EmailApplicationService → MailClient → SMTP`

```
Очередь mail.send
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
| `mailservice/infrastructure/messaging/consumer.py` | aio-pika consumer, топология RabbitMQ |
| `mailservice/infrastructure/smtp/client.py` | SMTP-клиент (SMTPS) |
| `mailservice/config/settings.py` | Настройки из `.env` / `.env.example` |
| `main.py` | Точка входа |
| `tests/` | Unit-тесты |

## Контракт сообщений

Сообщения приходят в очередь как JSON. Поддерживаются два типа:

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

### Топология RabbitMQ

Настройки **должны совпадать** с PomodoroTime:

| Переменная | Значение по умолчанию |
|------------|----------------------|
| `MAIL_EXCHANGE` | `mail.notifications` |
| `MAIL_QUEUE` | `mail.send` |
| `MAIL_ROUTING_KEY` | `email.send` |

Consumer при старте объявляет exchange, queue и binding (идемпотентно).

### Поведение при ошибках

| Ситуация | Действие |
|----------|----------|
| Невалидный JSON или неизвестный `type` | `reject` (без requeue) |
| Ошибка SMTP (временная) | `nack` с requeue |
| `EMAIL_ENABLED=false` | сообщение обрабатывается, SMTP не вызывается |
| SMTP не настроен | `EmailDeliveryError`, requeue |

---

## Связь с PomodoroTime

```
PomodoroTime API
    → NotificationService
    → RabbitMQ (очередь mail.send)
    → MailService consumer
    → SMTP
```

PomodoroTime **не содержит** SMTP-настроек — только публикует задачи в RabbitMQ.

> Совместный запуск обоих сервисов описан в [`../PomodoroTime/README-WORKSPACE.md`](../PomodoroTime/README-WORKSPACE.md).

---

## Установка и запуск

### Предварительные требования

- Python 3.13
- [Poetry](https://python-poetry.org/)
- RabbitMQ (локально или в Docker)
- SMTP-аккаунт (например, Yandex с паролем приложения «Почта»)

### 1) Установка зависимостей

```powershell
cd MailService
poetry install
```

### 2) Настройка окружения

```powershell
copy .env.example .env
```

Заполните `.env`:

```env
RABBITMQ_URL=amqp://guest:guest@localhost:5672/
MAIL_EXCHANGE=mail.notifications
MAIL_QUEUE=mail.send
MAIL_ROUTING_KEY=email.send

EMAIL_ENABLED=true
SMTP_FROM_EMAIL=ваш@yandex.ru
SMTP_HOST=smtp.yandex.ru
SMTP_PORT=465
SMTP_PASSWORD=пароль_приложения

LOG_LEVEL=INFO
```

### 3) RabbitMQ

Если RabbitMQ ещё не запущен:

```powershell
docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management-alpine
```

Management UI: http://localhost:15672 (`guest` / `guest`)

> **Важно:** нужен **один** экземпляр RabbitMQ на машине. Не поднимайте RabbitMQ одновременно из `PomodoroTime/docker-compose.yml` и `MailService/docker-compose.yml` — будет конфликт порта `5672`.

### 4) Запуск consumer

```powershell
poetry run python main.py
```

или:

```powershell
poetry run mailservice
```

Ожидаемый лог:

```
Starting MailService consumer
Waiting for mail messages on queue=mail.send
```

---

## Docker Compose

```powershell
docker compose up -d
```

| Сервис | Назначение | Порт |
|--------|------------|------|
| `rabbitmq` | Брокер сообщений | AMQP `5672`, UI `15672` |
| `mailservice` | Consumer | — |

Для dev рекомендуется поднимать RabbitMQ из compose PomodoroTime, а MailService запускать локально через Poetry — так проще отлаживать оба сервиса вместе.

---

## Тестирование

### Unit-тесты

```powershell
poetry run pytest tests -v
```

### Ручная проверка через RabbitMQ Management

1. Откройте http://localhost:15672
2. **Queues** → `mail.send` → **Publish message**
3. Payload:

```json
{"type": "welcome_email", "to": "ваш@email.com", "correlation_id": "test-1"}
```

4. В логах MailService: `Email sent successfully`

### Проверка через PomodoroTime

1. Запустите MailService и PomodoroTime (см. `README-WORKSPACE.md`)
2. Зарегистрируйтесь через Yandex OAuth **новым** аккаунтом с email
3. Лог PomodoroTime: `Published mail message type=welcome_email`
4. Лог MailService: `Email sent successfully`

---

## Переменные окружения

| Переменная | Обязательная | По умолчанию | Описание |
|------------|--------------|--------------|----------|
| `RABBITMQ_URL` | нет | `amqp://guest:guest@localhost:5672/` | URL брокера |
| `MAIL_EXCHANGE` | нет | `mail.notifications` | Exchange |
| `MAIL_QUEUE` | нет | `mail.send` | Очередь |
| `MAIL_ROUTING_KEY` | нет | `email.send` | Routing key |
| `EMAIL_ENABLED` | нет | `true` | `false` — consumer работает, SMTP не вызывается |
| `SMTP_FROM_EMAIL` | да* | — | Адрес отправителя |
| `SMTP_HOST` | нет | `smtp.yandex.ru` | SMTP-сервер |
| `SMTP_PORT` | нет | `465` | Порт (SMTPS) |
| `SMTP_PASSWORD` | да* | — | Пароль приложения |
| `LOG_LEVEL` | нет | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` |

\* Обязательны для реальной отправки писем.

---

## Частые проблемы

| Проблема | Решение |
|----------|---------|
| Порт `5672` занят | Один RabbitMQ; остановите лишний compose/контейнер |
| `SMTP authentication failed` | Проверьте `SMTP_FROM_EMAIL`, пароль приложения «Почта» в Yandex ID, доступ IMAP/SMTP в настройках почты |
| Письмо не уходит | `EMAIL_ENABLED=true`, SMTP заполнен, consumer запущен и подключён к очереди |
| Сообщения не приходят | Совпадают ли `MAIL_EXCHANGE`, `MAIL_QUEUE`, `MAIL_ROUTING_KEY` с PomodoroTime |
| PomodoroTime не публикует | `MAIL_NOTIFICATIONS_ENABLED=true` в `.env` PomodoroTime |

---

## Лицензия

MIT
