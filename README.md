<div align="center">

# Andruha WebSocket Gateway

Подключает клиентов Andruha к обмену сообщениями в реальном времени.

![Rust](https://img.shields.io/badge/Rust-000000?logo=rust&logoColor=white)
![Axum](https://img.shields.io/badge/Axum-000000)
![Apache Kafka](https://img.shields.io/badge/Kafka-231F20?logo=apachekafka&logoColor=white)
![Valkey](https://img.shields.io/badge/Valkey-194DA6)

</div>

---

## Назначение

- Принимает WebSocket-подключения к `/ws`, проверяет токен Identity и управляет временем жизни соединения.
- Публикует в Kafka команды отправки сообщений и обновления квитанций. Messages отвечает за доступ к диалогам, запись данных и окончательный результат команды.
- Читает события Messages через отдельный процесс-диспетчер и направляет уведомления к нужным соединениям через Valkey. Для восстановления клиент передаёт последний курсор в `sync.request.v1` и получает страницы событий через тот же WebSocket. Шлюз запрашивает их в Messages от имени пользователя.

## Локальная разработка

### В составе Andruha

Нужны Docker и Docker Compose v2. Запустите backend из корня Andruha, затем проверьте готовность WebSocket Gateway. [Руководство по запуску](https://github.com/yemeal/andruha-messenger/blob/main/docs/local-development.md)

```bash
docker compose exec -T websocket-gateway-service andruha-websocket-gateway healthcheck
```

Клиент подключается через API Gateway по адресу `ws://localhost:8080/ws` при стандартном порте. Полный цикл команд и событий через Kafka включается профилем `messaging-realtime`. [Настройка сквозного запуска](docs/realtime.md#сквозной-запуск)

### Сервис отдельно

Для нативной сборки нужны Rustup, C/C++ toolchain, CMake, OpenSSL и zlib. Версия Rust закреплена в [rust-toolchain.toml](rust-toolchain.toml). Из каталога сервиса запустите бинарник.

```bash
cargo run --locked
```

Проверки `GET /health/live` и `GET /health/ready` доступны на `http://127.0.0.1:8004`. Адрес меняется через `HOST` и `PORT`. Для подключения к `/ws` экспортируйте `WS_ALLOWED_ORIGINS` и `JWT_PUBLIC_KEYS` с путями к публичным ключам Identity. [Пример окружения](.env.example) · [Пример запуска с ключом](docs/realtime.md#параметры-запуска)

Для запуска в Docker соберите образ и запустите контейнер из того же каталога.

```bash
docker buildx bake -f compose.build.yml --load --set websocket-gateway-service.tags=andruha/websocket-gateway-service:local websocket-gateway-service
docker run --rm -p 127.0.0.1:18004:8004 andruha/websocket-gateway-service:local
```

HTTP-проверки контейнера доступны на `http://127.0.0.1:18004`.
Для подключения к `/ws` смонтируйте публичные ключи, передайте `JWT_PUBLIC_KEYS` и `WS_ALLOWED_ORIGINS` и укажите адрес Valkey, доступный из контейнера. [Параметры запуска](docs/realtime.md#параметры-запуска)

## Проверки

```bash
cargo test --locked
prek run --all-files
prek run --stage pre-push --all-files
```

Для хуков установите `prek` 0.5.3, например через `uv tool install prek==0.5.3`. Команда `prek install` подключает хуки Git. Сетевые тесты используют выделенные Kafka и Valkey. [Инструменты качества](docs/rust-quality-tooling.md) · [Запуск сетевых тестов](docs/realtime.md#сетевые-тесты)

## Документация

- [Настройка и протокол WebSocket Gateway](docs/realtime.md)
- [Документация Andruha](https://github.com/yemeal/andruha-messenger/tree/main/docs)
- [Межсервисные контракты](https://github.com/yemeal/andruha-messenger/tree/main/contracts)
