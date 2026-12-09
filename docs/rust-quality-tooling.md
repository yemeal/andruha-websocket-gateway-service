# Инструменты качества WebSocket Gateway

Сверено 3 декабря 2026 года. В Identity и Messages используются отдельные
проверки форматирования, линтинга, типов и тестов. Локальные команды описаны в
`prek.toml`, а CI проверяет текущую ревизию PR. Для Gateway ту же схему покрывают
Rustup, Rustfmt, Clippy, Cargo и `prek`.

| Проверка | Инструмент | Что контролирует |
|---|---|---|
| Версия компилятора | Rustup и `rust-toolchain.toml` | Закрепляют toolchain и компоненты Rustfmt и Clippy. Поле `rust-version` в Cargo задаёт минимальную поддерживаемую версию. [Rustup](https://rust-lang.github.io/rustup/overrides.html#the-toolchain-file), [Cargo Book](https://doc.rust-lang.org/cargo/reference/rust-version.html) |
| Форматирование | `cargo fmt --all -- --check` | Проверяет стиль и возвращает ошибку при расхождении. [Rustfmt](https://github.com/rust-lang/rustfmt#checking-style-on-a-ci-server) |
| Линтинг | `cargo clippy --locked --all-targets --all-features -- -D warnings` | Проверяет код и тестовые цели. Предупреждения завершают проверку ошибкой. Уровни отдельных lint закрепляются в Cargo, узкие исключения для тестов поддерживает Clippy. [Clippy](https://doc.rust-lang.org/clippy/continuous_integration/), [настройка lint](https://doc.rust-lang.org/cargo/reference/manifest.html#the-lints-section), [настройки Clippy](https://doc.rust-lang.org/clippy/lint_configuration.html) |
| Типы | `cargo check --locked --all-targets --all-features` | Компилирует код для проверки типов без финальной генерации машинного кода. `--locked` запрещает менять `Cargo.lock` в ходе проверки. [Cargo Book](https://doc.rust-lang.org/cargo/commands/cargo-check.html) |
| Git-хуки | Нативный `prek.toml` | Использует встроенные проверки файлов и локальные команды Cargo с `language = "system"` и `pass_filenames = false`. Rustup и Cargo должны быть доступны в `PATH`. [Локальные хуки](https://prek.j178.dev/local-hooks/), [стадии Git](https://prek.j178.dev/reference/configuration/#supported-git-hook-stages) |
| Границы слоёв | ast-grep 0.51.3 | Проверяет явные ссылки в синтаксическом дереве Rust. `prek` устанавливает версию в окружение архитектурного хука. Локальный запуск и CI используют этот хук. [Правила ast-grep](https://ast-grep.github.io/reference/rule.html), [конфигурация Gateway](../.github/architecture.yml) |
| Unit и интеграция | Cargo Test и cargo-llvm-cov | Выполняют тесты и собирают LCOV. Kafka и Valkey для сетевых интеграций запускаются изолированно в CI. [Cargo Book](https://doc.rust-lang.org/cargo/commands/cargo-test.html), [cargo-llvm-cov](https://github.com/taiki-e/cargo-llvm-cov), [CI Gateway](../.github/workflows/ci.yml) |

Точные команды и стадии задают [prek.toml](../prek.toml) и [CI](../.github/workflows/ci.yml).
Хук на push работает с файлами текущего checkout и берёт первый ref с коммитами.
Проверку ревизии PR обеспечивает CI. Обязательность статусов для слияния
настраивается в защите ветки GitHub. [Стадия pre-push](https://prek.j178.dev/reference/configuration/#pre-push),
[защита веток GitHub](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-protected-branches/about-protected-branches#require-status-checks-before-merging)

CI сохраняет отчёт LCOV. Покрытие кода дочерних процессов зависит от того,
успел ли процесс записать профиль и получил ли `LLVM_PROFILE_FILE`.
Существующие тесты runtime очищают окружение дочерней команды, а тесты
диспетчера завершают дочерний процесс принудительно.
[Параметры cargo-llvm-cov](https://github.com/taiki-e/cargo-llvm-cov/blob/v0.9.2/README.md#environment-variables)

## Зависимости и образ

- **Cargo Audit и RustSec.** Проверка читает `Cargo.lock` и сопоставляет
  зависимости с RustSec. CI Gateway публикует JSON и блокирует уязвимости,
  для которых заявлена исправленная версия. Обновление проверяется на
  совместимость с зависимостями сервиса при пересборке lockfile.
  [RustSec](https://rustsec.org/), [CI Gateway](../.github/workflows/ci.yml)
- **Trivy.** Проверка готового образа сохраняет отчёт, включая находки без исправлений. Для блокирующей
  проверки действуют `HIGH,CRITICAL` и `--ignore-unfixed` по правилам
  Andruha. Trivy определяет Rust-зависимости по `Cargo.lock` или по метаданным
  исполняемого файла, собранного cargo-auditable. Аудит Cargo остаётся отдельной
  проверкой зависимостей при сборке без таких метаданных.
  [Фильтры Trivy](https://trivy.dev/docs/latest/configuration/filtering/),
  [поддержка Rust в Trivy](https://trivy.dev/docs/latest/guide/coverage/language/rust/)
- **Cargo Deny.** Подходит для отдельной политики SPDX-лицензий, источников
  загрузки, запрещённых пакетов и нескольких версий одного пакета. Для
  проверки лицензий требуется согласованный список SPDX, для блокировки
  дубликатов требуется разбор фактического графа зависимостей. Проверка
  advisories использует ту же базу RustSec, что и Cargo Audit.
  [Проверки cargo-deny](https://embarkstudios.github.io/cargo-deny/checks/index.html),
  [политика лицензий](https://embarkstudios.github.io/cargo-deny/checks/licenses/cfg.html)

## Границы архитектуры

Слои Gateway организованы модулями одного Cargo-пакета. Cargo проверяет
видимость элементов, а ast-grep отклоняет явные ссылки из `domain` и
`application` на внешние слои и известные клиентские библиотеки. Зависимости
через реэкспорт, макросы и фактическую ответственность кода проверяют при
ревью по [AGENTS.md](../AGENTS.md). Изоляция средствами компилятора потребовала
бы отдельных Cargo-пакетов с явными зависимостями между ними.
[Rust Reference](https://doc.rust-lang.org/reference/visibility-and-privacy.html),
[Cargo Workspaces](https://doc.rust-lang.org/cargo/reference/workspaces.html)
