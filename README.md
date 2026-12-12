# WAWex

[English](#english) | [Русский](#русский)

---

## English

A lightweight, unofficial desktop client for WhatsApp built with **Rust** and **Tauri**.

> **Status:** Early / Work in Progress. Many features are still incomplete or being refined, **but the app is already usable** for daily messaging.

### Why WAWex?

- **Lightweight & Fast** — uses significantly less RAM and CPU than the official desktop client.
- **Stable Connection** — native Rust networking backend maintains a reliable session and reconnects cleanly.
- **View Deleted Messages** — keeps local history so messages deleted by the sender remain visible.
- **Local App Lock** — optional password lock screen stored locally.

### How It Works

WAWex runs a native Rust backend (`src-tauri`) that handles the WhatsApp protocol connection, encryption, media handling, and local SQLite session/message storage. The frontend (`ui/index.html`) is a lightweight single-page interface communicating with the Rust core via Tauri commands and events.

### Prerequisites

- [Rust](https://www.rust-lang.org/tools/install) (latest stable)
- [Tauri CLI](https://v2.tauri.app/start/prerequisites/) (`cargo install tauri-cli`)
- Platform WebView dependencies (on Windows 10/11, WebView2 is preinstalled)

### Running from Source

```bash
cd src-tauri
cargo tauri dev
```

### Building a Release Binary

```bash
cd src-tauri
cargo tauri build
```

The compiled executable and installer will be placed in `src-tauri/target/release/bundle/`.

### Disclaimer

WAWex is an independent, unofficial open-source project and is **not affiliated with, endorsed by, or connected to WhatsApp LLC or Meta Platforms, Inc.** Use at your own risk.

---

## Русский

Лёгкий неофициальный десктопный клиент для WhatsApp, написанный на **Rust** и **Tauri**.

> **Статус:** ранняя версия (в разработке). Многое ещё не доделано и дорабатывается, **но клиент уже полностью юзабельный** для повседневного общения.

### Зачем нужен WAWex?

- **Лёгкий и быстрый** — потребляет заметно меньше оперативной памяти и ресурсов ПК, чем официальный десктопный клиент.
- **Стабильное соединение** — нативный бэкенд на Rust уверенно держит сессию и корректно переподключается.
- **Просмотр удалённых сообщений** — история сохраняется локально, поэтому сообщения, удалённые собеседником, остаются видны.
- **Локальный пароль** — опциональная блокировка приложения паролем.

### Как это работает

Бэкенд на Rust (`src-tauri`) напрямую отвечает за работу с протоколом WhatsApp, шифрование, медиафайлы и локальную базу данных SQLite для сессии и истории сообщений. Фронтенд (`ui/index.html`) — лёгкий одностраничный интерфейс, который общается с Rust-ядром через команды и события Tauri.

### Требования

- [Rust](https://www.rust-lang.org/tools/install) (актуальная стабильная версия)
- [Tauri CLI](https://v2.tauri.app/start/prerequisites/) (`cargo install tauri-cli`)
- Зависимости WebView для вашей ОС (на Windows 10/11 WebView2 уже встроен)

### Запуск из исходников

```bash
cd src-tauri
cargo tauri dev
```

### Сборка релиза

```bash
cd src-tauri
cargo tauri build
```

Готовый `.exe` и установщик появятся в папке `src-tauri/target/release/bundle/`.

### Дисклеймер

WAWex — независимый неофициальный опенсорс-проект. Он **не связан с WhatsApp LLC или Meta Platforms, Inc.** Используйте на свой страх и риск.

---

## License / Лицензия

This project is licensed under the [MIT License](LICENSE).
