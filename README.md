# streaming_quotes

Клиент-серверная система стриминга биржевых котировок (TCP-подписка + UDP-поток + PING keep-alive).

## Сборка

```bash
cargo build
cargo test
```

Нужны Rust/Cargo и C/C++ linker.

**Windows (этот ПК):** из‑за кириллицы в пути профиля toolchain лежит на `D:\`:
- `RUSTUP_HOME=D:\rustup`, `CARGO_HOME=D:\cargo`
- MinGW: `D:\toolchains\winlibs\bin`

Удобный запуск:

```powershell
.\build.ps1            # cargo build
.\build.ps1 test       # cargo test
.\build.ps1 run --bin server
.\build.ps1 run --bin client -- 127.0.0.1:7878 9000 tickers.txt
```

## Запуск

Терминал A — сервер (TCP по умолчанию `127.0.0.1:7878`):

```bash
cargo run --bin server
# или явно:
cargo run --bin server -- 127.0.0.1:7878
```

Терминал B — клиент:

```bash
cargo run --bin client -- 127.0.0.1:7878 9000 tickers.txt
```

Аргументы клиента: `<tcp_addr> <udp_port> <tickers_file>`.

Второй клиент (другой UDP-порт и набор тикеров):

```bash
cargo run --bin client -- 127.0.0.1:7878 9001 assets/tickers.txt
```

## Формат файла тикеров

- один тикер на строку;
- пустые строки пропускаются;
- пробелы по краям обрезаются (`trim`);
- файл не должен быть пустым.

Справочник сервера: `assets/tickers.txt` (встраивается через `include_str!`).
Клиент читает свой файл (например корневой `tickers.txt`).

## Протокол

### TCP

Клиент отправляет одну строку:

```text
STREAM <udp_addr> <tickers>\n
```

Пример: `STREAM 127.0.0.1:9000 AAPL,TSLA\n`.

Сервер отвечает одной строкой:

| Ситуация | Ответ |
|---|---|
| Успех | `OK\n` |
| Мусор / неверная команда | `ERR invalid command\n` |
| Битый UDP-адрес | `ERR invalid udp address\n` |
| Пустой список тикеров | `ERR empty ticker list\n` |
| Тикер не из справочника | `ERR unknown ticker: …\n` |

После `OK` TCP-соединение **остаётся открытым**. Закрытие TCP клиентом останавливает соответствующий UDP-стрим на сервере. Несколько команд подряд в одном соединении не поддерживаются.

### UDP — котировки

Одна датаграмма — одна котировка:

```text
ticker|price|volume|timestamp_ms\n
```

Пробелы внутри полей не допускаются. Буфер приёма — 2 KiB.

### UDP — keep-alive

Клиент каждые ~2 с шлёт `PING\n` на адрес отправителя котировок.
Если сервер не получает PING дольше ~5 с, UDP-стрим для подписчика останавливается, поток завершается.

## Как проверить фильтрацию и тайм-аут PING

1. Запустить сервер.
2. Запустить клиент с `tickers.txt` (например `AAPL`, `TSLA`, `MSFT`) — в консоли только эти тикеры.
3. Остановить клиент (закрыть процесс / TCP) — через ~5 с сервер пишет в stderr, что стрим остановлен (также срабатывает при отсутствии PING).
4. Поднять два клиента на портах `9000` и `9001` с разными наборами тикеров — оба работают независимо.

Негативные проверки через `nc` / PowerShell (TCP):

```text
GARBAGE                 → ERR invalid command
STREAM bad AAPL         → ERR invalid udp address
STREAM 127.0.0.1:9000 ,,, → ERR empty ticker list
STREAM 127.0.0.1:9000 ZZZ → ERR unknown ticker: ZZZ
```

## Известные ограничения

- рассчитано на **IPv4** и **localhost** (`127.0.0.1`);
- UDP-сокет сервера биндится на `127.0.0.1:0` (эфемерный порт);
- обработка Ctrl+C в базовое ТЗ не входит — достаточно обрыва TCP и тайм-аута PING.
