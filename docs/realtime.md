# WebSocket Gateway. Настройка и протокол

## Роли и зависимости

| Процесс | Задача | Зависимости |
| --- | --- | --- |
| `andruha-websocket-gateway` | Принимает `/ws`, публикует команды и отправляет уведомления клиентам | Публичные ключи Identity для `/ws`, Kafka для команд, Valkey для доставки и квот |
| `andruha-websocket-gateway event-dispatcher` | Читает события Messages из Kafka и направляет уведомления к нужным соединениям | Kafka и тот же Valkey, что у шлюза |

HTTP и WebSocket обслуживают Axum, Tokio и Tower HTTP. Команды публикуют rskafka и Rustls, события читает rdkafka, к Valkey подключается redis-rs. [Cargo.toml](../Cargo.toml)

| Путь | Ответственность |
| --- | --- |
| `src/domain` | Состояние сессии, модели и инварианты команд |
| `src/application` | Приём команд и доставка уведомлений в очереди соединений |
| `src/infrastructure` | Адаптеры JWT, Kafka и Valkey, проверка событий Messages |
| `src/entrypoints` | HTTP, WebSocket и процесс чтения событий |
| `src/core`, `src/bootstrap.rs` | Конфигурация, сборка компонентов, запуск и завершение |

## Параметры запуска

Процесс читает переменные окружения. Скопируйте нужные значения из примера в окружение запуска. `HOST` и `PORT` по умолчанию равны `127.0.0.1` и `8004`. Docker-образ слушает `0.0.0.0:8004`. `LOG_LEVEL` задаёт уровень логирования, `DEV_LOGS=false` включает JSON, `MUTE_LOGGERS` принимает список целей tracing через запятую, например `hyper,rskafka`. [.env.example](../.env.example)

Для ручного подключения клиента из каталога сервиса экспортируйте `WS_ALLOWED_ORIGINS` и `JWT_PUBLIC_KEYS`. Пример PowerShell использует ключ стенда Andruha и стандартные адреса Vite. Для отдельного checkout укажите свой абсолютный путь к публичному ключу Identity и соответствующий идентификатор ключа.

```powershell
$env:WS_ALLOWED_ORIGINS = "http://localhost:5173,http://127.0.0.1:5173"
$publicKeyPath = (Resolve-Path ../../../.secrets/identity/jwt-public.pem).Path
$env:JWT_PUBLIC_KEYS = @{ "identity-v1" = $publicKeyPath } | ConvertTo-Json -Compress
cargo run --locked
```

Для ручного запуска диспетчера настройте `WS_VALKEY_URL`, `WS_KAFKA_BOOTSTRAP_SERVERS`, учётные данные Kafka и отдельный `PORT`, если шлюз запущен на том же хосте. `WS_KAFKA_DISPATCHER_GROUP` должна быть одинаковой у всех реплик диспетчера.

```bash
cargo run --locked -- event-dispatcher
```

### Сквозной запуск

В корневом Compose без адреса брокера шлюз принимает WebSocket-соединения и регистрирует маршруты в Valkey. Для отправки сообщений, квитанций и уведомлений нужны Kafka и профиль `messaging-realtime`. Он добавляет Kafka-роли Messages и диспетчер событий WebSocket. Подготовьте брокер, топики и права доступа из следующего раздела.

В `.env` Andruha задайте `WS_KAFKA_BOOTSTRAP_SERVERS`, параметры издателя `WS_KAFKA_SASL_*`, диспетчера `WS_DISPATCHER_KAFKA_SASL_*` и Kafka-ролей Messages. Оба WebSocket-процесса используют единый `WS_VALKEY_URL`. По умолчанию в Compose это `redis://valkey:6379`.

```bash
docker compose --profile messaging-realtime up -d --build
docker compose exec -T websocket-gateway-service andruha-websocket-gateway healthcheck
```

Базовый запуск, настройка ключей и корневой `.env` описаны в руководстве Andruha. [Быстрый запуск Andruha](https://github.com/yemeal/andruha-messenger#быстрый-запуск)

### Топики и доступ к Kafka

| Топик | Доступ |
| --- | --- |
| `messaging.commands.v1` | Шлюзу нужны права Describe и Write |
| `messaging.events.v1` | Диспетчеру нужны права чтения топика и его группы потребителей |
| `messaging.events.v1.dlq` | Диспетчеру нужна запись, чтение выдаётся роли разбора ошибок |

Создайте топики заранее. Лимит записи для DLQ должен вмещать запись исходного топика в Base64 с метаданными, например 2 МиБ при лимите исходной записи 1 МиБ. После изменения количества партиций топика команд перезапустите шлюз.

Для общего брокера используйте SASL_SSL. При ручном запуске задайте `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` и при необходимости `KAFKA_SASL_MECHANISM`, по умолчанию `SCRAM-SHA-512`. Для брокера с частным CA передайте его PEM через `KAFKA_SSL_CA_FILE`. При использовании Compose сопоставьте настройки с выбранной ролью контейнера. Для выделенного локального тестового брокера доступен режим `KAFKA_ALLOW_LOCAL_PLAINTEXT=1` с адресами брокера и `HOST` на loopback.

## Поведение WebSocket

### Подключение и завершение

Шлюз сверяет Origin с точным списком и проверяет JWT из cookie `access_token`. Проверка включает RS256, `kid`, issuer, аудиторию WebSocket и срок действия. Значение `JWT_ISSUER` по умолчанию — `andruha-identity-service`.

Valkey хранит маршрут отдельно для каждого соединения и обслуживает каналы `andruha:ws:v1:gateway:*`. Маршрут живёт 75 секунд. Шлюз отправляет WebSocket Ping каждые 25 секунд. Соответствующий Pong в пределах 10 секунд продлевает маршрут.

Лимит входящего кадра и собранного входящего сообщения — 64 КиБ, текста сообщения — 4096 символов после нормализации. Очередь выхода ограничена 256 кадрами. Переполнение, потеря подписки Valkey или истечение ожидания Pong закрывают соединение с кодом `1013`. Истечение срока JWT закрывает соединение с кодом `4401`, штатная остановка процесса — с кодом `1012`.

### Команды

Каждый входящий текстовый кадр содержит `type`, UUID `requestId` и `payload`.

| Тип | Поля `payload` |
| --- | --- |
| `message.send.v1` | `dialogId`, UUIDv7 `clientMessageId`, необязательный `text`, массив `attachmentIds` |
| `receipt.advance.v1` | `dialogId`, `kind` со значением `DELIVERED` или `READ`, `throughMessageId` |

Шлюз берёт пользователя из проверенного JWT, передаёт `requestId` как `correlationId` и использует `dialogId` для ключа Kafka-записи. После подтверждения брокера выдаёт `command.accepted.v1` с `commandId`, `commandType` и, для отправки, `clientMessageId`. Окончательный статус отправки определяет Messages.

Установите `MESSAGING_RECEIPT_WRITES_ENABLED=true` в общем окружении, когда запись квитанций включена в Messages. При выключенной настройке шлюз возвращает `command.receipts_disabled`. `WS_MESSAGE_ATTACHMENTS_ENABLED=true` разрешает передавать ID готовых вложений в Messages через Kafka. Messages проверяет объекты перед записью. При выключенной настройке отправка с вложениями возвращает `command.attachments_disabled`.

Общая квота в Valkey допускает 20 команд пользователя за 10 секунд на всех шлюзах и 10 команд на один сокет за то же окно. Ответ `error.v1` с кодом `rate_limited` содержит `retryAfterMs`. Сбой Valkey при проверке квоты даёт повторяемую ошибку `transport.unavailable`. При повторяемой ошибке отправки сохраняйте прежний `clientMessageId`.

### Уведомления и синхронизация

| Исходящий кадр | Поля и смысл |
| --- | --- |
| `connection.ready.v1` | `payload.connectionId` после регистрации и флаги `syncAvailable`, `sendAvailable`, `receiptsAvailable` в `payload` |
| `sync.required.v1` | `eventId`. Клиент запрашивает изменения через `sync.request.v1` |
| `sync.page.v1` | UUID `requestId` запроса, `payload.items`, `payload.cursor`, `payload.hasMore` |
| `message.persisted.v1` | `eventId`, `requestId`, `payload.clientMessageId`, `payload.messageId` |
| `message.rejected.v1` | `eventId`, `requestId`, `payload.clientMessageId`, `payload.code`, `payload.retryable` |
| `auth.expiring.v1` | Сигнал обновить токен перед истечением |
| `typing.watched.v1` | Подтверждённый `payload.dialogId` либо `null`, если подписка снята или диалог недоступен |
| `typing.changed.v1` | `dialogId`, `userId`, `leaseId`, `state`, `expiresAt` и остаток срока `expiresInMs` |
| `presence.snapshot.v1` | `requestId`, `payload.dialogId`, `payload.items`, `payload.retryable` |
| `presence.changed.v1` | `payload.dialogId` и состояние собеседника |
| `presence.list.snapshot.v1` | `requestId`, `payload.items` с `userId` и `online`, `payload.retryable` |
| `presence.list.changed.v1` | `requestId` подписки и изменившиеся `payload.items` |

При настроенном журнале Messages шлюз объявляет `syncAvailable: true`. После подключения, переподключения и по уведомлениям `sync.required.v1` или `message.persisted.v1` клиент отправляет кадр с типом `sync.request.v1`, новым UUID `requestId` и `payload.cursor`. Для первого чтения курсор равен `null`. Клиент применяет события с учётом `eventId` и версий, сохраняет курсор и при `hasMore: true` запрашивает следующую страницу даже после пустой страницы.

Шлюз вызывает внутренний `GET /api/v1/dialogues/sync` с токеном текущей сессии. Messages проверяет права доступа и формирует до 25 событий, включая изменения групп, удаления, квитанции и результаты отправки. Лимит ответа Messages составляет 2 МиБ, тайм-аут 5 секунд. На соединение допускается одно активное чтение с интервалом между стартами от 100 мс. Параллельный запрос получает `error.v1` с кодом `transport.busy`. При `transport.unavailable` клиент повторяет чтение с паузой. При `invalid_cursor` или `full_resync_required` он начинает заново с `null` и обновляет снимки списка и открытой истории. Токен и содержимое события в уведомлениях Valkey не передаются.

Диспетчер подтверждает Kafka offset после передачи уведомления в Valkey, исчерпания трёх попыток маршрутизации или подтверждённой записи невалидного события в DLQ. Источник состояния для восстановления — синхронизация Messages. [Схемы межсервисных сообщений](https://github.com/yemeal/andruha-messenger/tree/main/contracts)

### Набор текста

`WS_MESSAGES_BASE_URL` задаёт HTTP origin Messages во внутренней сети. При настроенном Valkey шлюз добавляет `typingAvailable`, `typingListAvailable` и `typingGroupAvailable` в `connection.ready.v1`. Сокет отправляет `typing.watch.v1` с `payload.dialogId` при открытии чата и с `null` при закрытии. Шлюз проверяет участие через авторизованное чтение карточки Messages.

При `typingListAvailable` клиент может передать `payload.includeList: true`, чтобы получать личные сигналы для списка на том же сокете. `false` снимает эту подписку. Сокеты без этого поля по умолчанию получают набор только из открытого чата. При `typingGroupAvailable` клиент может передать `groupRevision` с версией открытой группы, чтобы заново подтвердить подписку после изменения состава.

`typing.started.v1` и `typing.stopped.v1` содержат только `payload.dialogId`. Начало и продление ограничены одним сигналом за три секунды на подписку. Личный сигнал адресован собеседнику, групповой — узлам с подтверждёнными подписками на текущую версию открытой группы. Диспетчер приносит следующую версию из `group.lifecycle.v1`, предыдущая перестаёт принимать новые сигналы. Присутствие остальных участников группы не требуется для публикации. Очередь набора пропускает кадры при переполнении. Клиент хранит индикатор до пяти секунд и снимает сигнал каждого устройства по его `leaseId`.

### Присутствие и последний визит

Для `presenceAvailable: true` настройте `WS_PROFILE_BASE_URL` и отдельный `WS_PROFILE_PRESENCE_TOKEN`, совпадающий с `INTERNAL_API_PRESENCE_TOKEN` в User Profile. Шлюз использует Valkey и авторизованное чтение Messages. В Compose задаётся общий `PROFILE_PRESENCE_TOKEN`.

`presence.watch.v1` содержит UUID `requestId` и `payload.dialogId`. Для личного чата шлюз сам находит собеседника и отдаёт снимок, затем обновления до ухода из чата или конца сессии. `null` снимает подписку. Для группы передайте до 50 `payload.memberIds` из видимых строк. Шлюз сверит их с текущим составом и вернёт снимок участников, доступных по данным User Profile. Снимок группы действует для текущего набора строк. Кадр запрашивается при открытии панели, смене видимых строк или переподключении.

При `presenceListAvailable` кадр `presence.list.watch.v1` принимает до 50 `payload.dialogIds` из видимых строк личных чатов. Пустой массив снимает подписку. Шлюз сверяет карточки с авторизованным списком в Messages, сохраняет соответствия на время WebSocket-сессии и подписывается на переходы в Valkey одной операцией. Для онлайн-точек не требуется чтение User Profile. Снимок и последующие изменения привязаны к `requestId` подписки.

Состояние включает `userId`, `online`, `lastSeenAt` в миллисекундах Unix или `null` и `expiresInMs` для онлайн-строки группы. После истечения этого срока клиент скрывает отметку «в сети». При временной недоступности возвращается пустой снимок с `retryable: true`. Клиент запрашивает новый снимок после переподключения, чтобы восстановить пропущенные переходы. [Семантика доставки Valkey Pub/Sub](https://valkey.io/topics/pubsub/#delivery-semantics)

Pong обновляет существующий маршрут и отметку активности одной операцией Valkey. Наблюдатели Direct получают состояние через очереди, которые хранят последнее изменение. Штатное закрытие последнего сокета фиксирует время закрытия. При потере процесса обработчик сроков проверяет маршруты и переносит в пакет последний подтверждённый момент. До 100 записей за запрос отправляются в User Profile. Подтверждение удаляет только записи с совпадающим временем, поэтому повторная отправка безопасна. Частота фоновой проверки составляет один проход каждые две секунды на шлюз.

## Диагностика

`GET /health/live` возвращает `200 {"status":"ok"}`. `GET /health/ready` отвечает `200 {"status":"ready"}` после запуска настроенных компонентов и `503 {"status":"unavailable"}` при недоступности зависимости или завершении. HTTP-ответы включают `X-Request-Id`. При настроенной Kafka сервер проверяет доступность партиций командного топика. Диспетчер проверяет назначение партиций, доступность Valkey и метаданные событийного топика. При сбое Kafka `/health/live` остаётся доступен.

### Сетевые тесты

Подготовьте выделенные Kafka и Valkey. Создайте `messaging.commands.v1`, `messaging.events.v1` и `messaging.events.v1.dlq`. Из каталога сервиса укажите адреса тестовых зависимостей. Пример для PowerShell.

```powershell
$env:WS_TEST_KAFKA_BOOTSTRAP = "127.0.0.1:29092"
$env:WS_TEST_VALKEY_URL = "redis://127.0.0.1:26379"
cargo test --locked --all-targets -- --include-ignored
```

Конфигурация тестового брокера и запуск сетевых проверок приведены в CI. [Workflow CI](../.github/workflows/ci.yml)
