# 🚀 Robinhood Chain SeaDrop Mint Bot

Высокопроизводительный микросекундный бот на **Rust** для участия в конкурентных минтах на платформе **OpenSea SeaDrop** в сети **Robinhood Chain** (Arbitrum Orbit / Nitro L2, Chain ID `4663`).

Бот спроектирован по принципам **Scientific HFT**:
* **Параллельный Dual-Fire движок на независимых физических ядрах**: одновременная аппаратная отправка транзакции через два изолированных Keep-Alive TLS-сокета с привязкой к разным ядрам процессора (`primary_core_id` и `fallback_core_id`) и раздельным аппаратным очередям сетевой карты AWS ENA (XPS).
* **Топологическая защита от Hyper-Threading (HT) Siblings**: строгая изоляция потоков Primary и Fallback по разным физическим ядрам кристалла (исключение конкуренции за ALU, execution ports и кэш L1/L2 при 100% spin-wait).
* **Безопасный жизненный цикл сокетов и предварительный прогрев**: подключение TLS-сокетов ровно в момент $T - 5$с (защита от Envoy `idle_timeout` 30–60с) и зондирование сокета на $T - 4$с через `eth_sendRawTransaction("0x00")` с полным дренажем ответа до $T - 3$с, гарантирующее 100% чистый HTTP/1.1 пайплайн перед спин-лупом.
* **Наносекундный тайминг планировщика**: прецизионный расчет меток времени в наносекундах (`as_nanos()`), устраняющий квантование миллисекунд и обеспечивающий аппаратную точность попадания в цель (джиттер ~250 нс).
* **Маскировка User-Agent под Google Chrome**: полная маскировка всех низкоуровневых HTTP-запросов под браузер Google Chrome для обхода эвристических фильтров AWS WAF и Envoy BadBots (устранение риска 403 Forbidden).
* **Низкоуровневый сетевой стек и mlockall**: сокеты `socket2` с флагами `TCP_NODELAY`, `TCP_QUICKACK`, агрессивным `TcpKeepalive` (1с/1с/3), мгновенным откликом на пустую запись `Poll::Ready(Ok(0))`, динамическим снятием `RLIMIT_MEMLOCK` через libc и блокировкой адресного пространства в RAM (`mlockall`).
* **Nitro Feed Decoder с криптографической аутентификацией**: чтение WebSocket Sequencer Feed в реальном времени, Brotli-распаковка, парсинг RLP-конвертов и верификация каждой подписи `signatureV2` через ecrecover.
* **Привязка корня доверия к Ethereum L1**: криптографическое доказательство авторизации секвенсора через контракт `SequencerInbox.isBatchPoster(address)` на Ethereum Mainnet.
* **Эмпирическая калибровка тайминга $S^*$**: расчет оптимального момента отправки ($\Delta \tau$) через **Randomized Block Design (RBD)**, защита от отравления Keep-Alive сокетов, отслеживание фазового перехода блока миллисекундной точности и строгий контроль жизненного цикла nonce.
* **5-стадийная верификация выполнения**: сквозной контроль от сокета до ончейн-логов `Transfer(from=0x0)` с отказоустойчивым дренажем ответа со второго сокета в случае сбоя первого.

---

## Содержание
1. [Требования и установка](#1-требования-и-установка)
2. [Структура проекта](#2-структура-проекта)
3. [Настройка конфигурации (`config.toml`)](#3-настройка-конфигурации-configtoml)
4. [Пошаговый процесс: от тестов до боевого запуска](#4-пошаговый-процесс-от-тестов-до-боевого-запуска)
   * [Этап 1: Проверка целостности и unit-тесты](#этап-1-проверка-целостности-и-unit-тесты)
   * [Этап 2: Проверка доверия секвенсора на Ethereum L1](#этап-2-проверка-доверия-секвенсора-на-ethereum-l1)
   * [Этап 3: Бенчмарк сетевых маршрутов (выбор быстрейшего IP)](#этап-3-бенчмарк-сетевых-маршрутов-выбор-быстрейшего-ip)
   * [Этап 4: Проверка и пассивная калибровка Sequencer Feed](#этап-4-проверка-и-пассивная-калибровка-sequencer-feed)
   * [Этап 5: Предполётная разведка и симуляция (`recon`)](#этап-5-предполётная-разведка-и-симуляция-recon)
   * [Этап 6: Эмпирическая активная калибровка опережения ($S^*$)](#этап-6-эмпирическая-активная-калибровка-опережения-s)
   * [Этап 7: Боевой запуск (`run`)](#этап-7-боевой-запуск-run)
5. [Справочник команд CLI](#5-справочник-команд-cli)
6. [Архитектура 5-стадийной верификации](#6-архитектура-5-стадийной-верификации)
7. [Часто задаваемые вопросы и Troubleshooting](#7-часто-задаваемые-вопросы-и-troubleshooting)

---

## 1. Требования и установка

### Системные требования
* **ОС**: Linux (Ubuntu 22.04 LTS / Debian / Amazon Linux 2023 рекомендуется для production VPS) или macOS (для локальной разработки и тестов).
* **Rust**: `rustc` и `cargo` версии 1.80.0 или новее.
* **Сетевое размещение**: Для минимального пинга к секвенсору Robinhood Chain (`sequencer.mainnet.chain.robinhood.com`) рекомендуется инстанс в регионе **AWS us-east-2 (Ohio)** — `c6in.2xlarge` с `--cpu-options CoreCount=4,ThreadsPerCore=1` (усиленный сетевой контроллер Nitro, 4 чистых физических ядра без HT-сиблингов). Перед боем промерьте все три физические AZ (`use2-az1/2/3`) через `./scripts/map_az.sh bench`.

### Быстрое развёртывание на AWS EC2 (в 1 команду)
Для полностью автоматизированного развёртывания бота с вашей локальной машины на арендованный сервер AWS EC2 подготовлен скрипт `scripts/deploy.sh`:

```bash
# Развёртывание по SSH-ключу (синхронизация файлов + тюнинг ОС + нативная сборка):
./scripts/deploy.sh -h ubuntu@3.14.15.92 -i ~/.ssh/aws-key.pem

# Или через позиционные аргументы:
./scripts/deploy.sh ubuntu@3.14.15.92 ~/.ssh/aws-key.pem

# Или через Makefile:
make deploy HOST=ubuntu@3.14.15.92 KEY=~/.ssh/aws-key.pem

# Или просто запустить без аргументов (скрипт интерактивно запросит IP и путь к ключу):
./scripts/deploy.sh
```

**Что автоматически делает `scripts/deploy.sh`:**
1. **Проверка подключения**: валидирует SSH-ключ (автоматически выставляет безопасные права `chmod 600`) и проверяет связь с EC2.
2. **Синхронизация файлов**: передаёт проект через `rsync`, исключая `target/`, `.git/`, временные логи и дампы.
3. **Настройка сервера**: удалённо запускает `setup_aws_hft.sh` (установка компиляторов, тулчейна Rust, Chrony PTP 169.254.169.123, CPU governor `performance`, снятие memlock лимитов, sysctl тюнинг сокетов и сети).
4. **Сборка под процессор хоста**: компилирует бинарник с `target-cpu=native` (AVX-512/AVX2) и назначает Linux capabilities (`make setcap`).
5. **Автоматический вход в интерактивный SSH-терминал**: сразу после успешной сборки скрипт автоматически переводит ваш локальный терминал в интерактивную сессию на сервере прямо в рабочей папке бота (`~/robinhood-mint-bot`), чтобы вы могли немедленно начать работу!

Дополнительные флаги:
* `--no-ssh` / `--no-attach`: не входить в интерактивный шелл по окончании (просто завершить скрипт).
* `--skip-setup`: пропустить этап настройки ОС (если сервер уже настроен, для быстрого обновления кода).
* `--skip-build`: только передать файлы без компиляции.
* `--test`: выполнить `cargo test` на удалённом сервере после сборки.

### Ручная настройка сервера на AWS EC2 (если вы уже подключены по SSH)
Если вы находитесь внутри арендованного инстанса:
```bash
sudo ./scripts/setup_aws_hft.sh
```
**Что автоматически делает скрипт:**
1. **Отключает автообновления и системные таймеры**: навсегда маскирует `unattended-upgrades`, `apt-daily.timer`, `apt-daily-upgrade.timer` и настраивает `/etc/apt/apt.conf.d/` (`APT::Periodic::Update-Package-Lists "0"`), устраняя риск захвата dpkg-локов и фоновой компиляции пакетов.
2. **Маскирует 25+ фоновых служб-пожирателей CPU и I/O**:
   * Тяжёлые индексаторы диска: `man-db.timer` (100% CPU при переиндексации man-страниц), `plocate-updatedb.timer` / `mlocate`, `fstrim.timer` (SSD TRIM вызывает задержки ввода-вывода в десятки миллисекунд), `e2scrub_all.timer`.
   * Телеметрия и сбор дампов: `motd-news.timer`, `apport.service` (краш-дампы), `whoopsie.service`, `popularity-contest`, `ubuntu-advantage.service`.
   * Демоны контейнеров и троттлинга: `snapd.service` / `snapd.refresh.timer` (фоновое обновление snap-пакетов), `ondemand.service` (сброс governor через 60 сек после старта), `systemd-oomd.service` (агрессивный киллер процессов), `multipathd.service`.
   * Динамический балансировщик прерываний: `irqbalance.service` (предотвращает спонтанную миграцию сетевых прерываний на выделенное HFT-ядро процессора).
3. Обновляет пакеты ОС и устанавливает полный C/C++ тулчейн (`build-essential`, `gcc`, `g++`, `clang`, `lld`, `cmake`, `pkg-config`, `libssl-dev`, `git`, `htop`, `tmux`, `ethtool`, `cpufrequtils`).
4. Устанавливает и настраивает Rust & Cargo (`stable`) с глобальной доступностью бинарников в `/usr/local/bin`.
5. Настраивает аппаратную синхронизацию времени **AWS Time Sync Service (Chrony PTP 169.254.169.123)** с частым шагом синхронизации.
6. Переводит CPU Governor в режим максимальной производительности (`performance`) на всех ядрах с фиксацией в `/etc/default/cpufrequtils` и отключением глубоких C-states энергосбережения.
7. Снимает лимиты `memlock unlimited` (для `mlockall`), `nofile 1048576` и `rtprio 99`.
8. Применяет низкозадержечный твикинг ядра Linux и сокетов (`net.ipv4.tcp_slow_start_after_idle = 0`, busy-polling, `kernel.nmi_watchdog = 0`, `kernel.timer_migration = 0`, `kernel.sched_rt_runtime_us = -1`, `vm.stat_interval = 10`).
9. Отключает адаптивный коалесцинг прерываний на сетевой карте (ENA / virtio) через `ethtool` и расширяет кольцевые буферы RX/TX до 4096.

### Локальная сборка проекта (с оптимизациями под текущий процессор)
Для достижения абсолютного максимума производительности проект собирается через `Makefile`, который автоматически применяет флаги `target-cpu=native`, `lto=fat`, `codegen-units=1` и `panic=unwind` (паника fallback-воркера не должна убивать успешный primary-выстрел):
```bash
# Сборка бинарника с оптимизацией под микроархитектуру хоста:
make build

# Назначение Linux capabilities для SO_BUSY_POLL, mlockall и RT-привязки ядер (только на Linux):
make setcap

# Или запуск тестов:
make test

# Гейт качества: rustfmt --check + clippy -D warnings (все линты включены в Cargo.toml):
make lint

# Полный гейт: lint + test + архитектурные линты deslop-please:
make verify

# Просмотр интерактивного меню всех команд:
make help
```

---

## 2. Структура проекта

```text
.
├── Cargo.toml                      # Манифест Rust, зависимости и жёсткие [lints.*]
├── clippy.toml                     # Пороги clippy (120 строк, 6 аргументов) + исключения для тестов
├── rustfmt.toml                    # Форматтер (edition 2024, width 100)
├── config.toml                     # Главный файл конфигурации бота
├── src/
│   ├── main.rs                     # CLI (clap) и маршрутизация команд
│   ├── runtime.rs                  # mlockall, pinning, SCHED_FIFO, часы, bounded spin, padded atomics
│   ├── race/
│   │   ├── mod.rs                  # Оркестратор: prepare → feed → ingress → dispatch
│   │   ├── worker.rs               # Тёплый воркер на маршрут (владеет сокетом, сам таймится)
│   │   └── stages.rs               # Стадии 2-5: JSON-RPC, feed, receipt, дашборд
│   ├── config.rs                   # Парсинг и валидация конфигурации
│   ├── recon.rs                    # Предполётная ончейн-разведка и симуляция
│   ├── benchmark.rs                # Симметричный HTTP Keep-Alive бенчмарк маршрутов
│   ├── calibrate/                  # Калибровка: boundary, artifact, probe, prestage, stream, feed_tools
│   ├── signer.rs                   # Сборка и подпись EIP-1559 транзакций
│   ├── contracts/
│   │   ├── seadrop.rs              # ABI SeaDrop, ERC-721, ArbGasInfo (0x6c)
│   │   └── l1.rs                   # ABI Ethereum L1 SequencerInbox
│   └── transport/                  # Глубокий модуль: Endpoint, Ingress, FeedSession, PhaseTracker
│       ├── ingress.rs              # DNS/TLS, TCP-тюнинг, preencrypt, raw send, drain
│       ├── prepared_tls.rs         # PreparedRecord и валидация одной TLS 1.3 записи
│       ├── phase.rs                # Оценка фазы блочных часов (левый край B_last<T)
│       ├── feed_decoder.rs         # Декод Nitro-фреймов и ecrecover
│       ├── feed_session.rs         # Долгоживущая сессия фида с авто-реконнектом
│       └── response.rs             # HTTP/1.1 парсер и JSON-RPC хелперы
└── tests/
    └── fixtures/
        └── verified_message.json   # Подлинный эталонный фрейм Nitro Feed для тестов
```

---

## 3. Настройка конфигурации (`config.toml`)

Все параметры бота настраиваются в файле `config.toml` в корне проекта.

```toml
[network]
chain_id = 4663                                          # Robinhood Mainnet (46630 для Testnet)
sequencer_domain = "sequencer.mainnet.chain.robinhood.com"
sequencer_feed_ws = "wss://feed.mainnet.chain.robinhood.com"
read_rpc_url = "https://rpc.mainnet.chain.robinhood.com"
l1_rpc_url = "https://ethereum-rpc.publicnode.com"       # Ethereum Mainnet RPC для проверки корня доверия
l1_sequencer_inbox = "0xBd0D173EEb87D57A09521c24388a12789F33ba96" # Официальный L1 SequencerInbox
sequencer_signer_address = "0xDaa526086787d9DEbE1D7F3FFdb1fE50cf8687F4" # Авторизованный BatchPoster

# Закрепление за конкретным IP секвенсора (например, "3.141.111.43:443")
# Если оставить пустую строку "", бот выберет IP через DNS
selected_ingress_ip = ""

# Второй, физически другой Envoy IP для настоящего Dual-Fire.
# `make benchmark` печатает готовую пару primary/fallback. Пусто = оба сокета в один IP.
fallback_ingress_ip = ""

[wallet]
# Приватный ключ кошелька (HEX). Рекомендуется экспортировать через переменную окружения!
private_key = ""

[drop]
seadrop_address = "0x00005EA00Ac477B1030CE78506496e8C2dE24bf5" # Контракт OpenSea SeaDrop
nft_contract = "0x116EaA62241751E0c98dA43d458600c6C17cD361"    # Целевой NFT-контракт
fee_recipient = "0x0000a26b00c1F0DF003000390027140000fAa719"   # Валидный адрес получателя комиссии SeaDrop
quantity = 1                                                    # Количество токенов для минта

[timing]
target_timestamp = 0         # 0 = бот сам прочитает startTime из контракта SeaDrop
submission_offset_ms = 0     # Базовое смещение (автоматически переопределяется файлом calibration.json)
spin_lead_time_ms = 30       # Окно горячего спина каждого изолированного воркера перед выстрелом
gas_limit = 800000           # Лимит газа для вызова mintPublic с запасом
base_fee_multiplier = 3.0    # Множитель к L2 Base Fee из ArbGasInfo (защита от скачков цены газа)
max_priority_fee_per_gas = 0 # Чаевые валидатору (0.00 Gwei)
primary_core_id = 1          # Выделенное ядро CPU для Primary HFT-потока (физическое ядро 1)
fallback_core_id = 2         # Выделенное ядро CPU для Fallback HFT-потока (физическое ядро 0/2, НЕ брат Primary!)
enable_dual_fire = true      # Режим параллельной отправки (Dual-Fire) через два сокета на разных ядрах

# Pre-staging: 0 = выключено. Включать только после `make prestage` на живом Envoy.
prestage_lead_ms = 0

# off | report | adjust. report = прогноз в лог, стрельба по статическому S*.
phase_mode = "report"

# Заполняется из calibration.json -> optimal_edge_offset_ms.
# Пока ключ отсутствует, adjust отказывается менять время выстрела.
# phase_delta_edge_ms = -3.0

phase_freeze_lead_ms = 300   # За сколько мс до T фиксируется фазовый прогноз
enable_sched_fifo = true     # Linux: SCHED_FIFO только на двух короткоживущих firing-потоках
sched_fifo_priority = 80
```

### Безопасное задание приватного ключа
Чтобы случайно не закоммитить приватный ключ в репозиторий, рекомендуется задавать его через переменную окружения:
```bash
export ROBINHOOD_PRIVATE_KEY="0x1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"
```
Бот отдаёт переменной `ROBINHOOD_PRIVATE_KEY` наивысший приоритет над файлом `config.toml`.

---

### 🔬 Аппаратная топология ядер CPU и защита от Hyper-Threading (HT) Siblings

В высокочастотных системах со спин-локом (`spin_loop`) выбор ядер процессора имеет определяющее значение:

#### 1. В чём опасность формулы `core_primary + 1`?
На виртуальных машинах AWS (например, `c6in.xlarge`) 4 vCPU — это **логические потоки Hyper-Threading**, а реальных физических ядер всего **два** (по 2 HT-потока на ядро).  
Каждое физическое ядро делит между своими потоками-братьями (Thread Siblings) общие конвейеры вычислений (ALU), порты исполнения и кэши данных/инструкций L1/L2.  
* Если потоки Primary и Fallback окажутся на **одном физическом ядре**, при входе в 100% spin-wait за 30 мс до старта они начнут **душить друг друга**, деля вычислительные ресурсы кристалла пополам.
* Скорость выполнения каждого из них деградирует на **30–50%**, порождая непредвиденный джиттер в десятки микросекунд.

Поэтому Primary и Fallback **ОБЯЗАТЕЛЬНО должны располагаться на РАЗНЫХ физических ядрах**, а их номера настраиваются независимо в `config.toml`.

#### 2. Как определить реальную топологию процессора (`lscpu -e`)
На сервере Linux выполните команду:
```bash
lscpu -e
```
Она выведет карту привязки логических CPU к физическим кристаллам:
```text
CPU NODE SOCKET CORE L1d:L1i:L2:L3
0    0      0      0  0:0:0:0       <-- Физическое ядро 0 (Поток 1) [ОС, демоны, Tokio, Feed]
1    0      0      1  1:1:1:0       <-- Физическое ядро 1 (Поток 1) [PRIMARY HFT CORE]
2    0      0      0  0:0:0:0       <-- Физическое ядро 0 (Поток 2 / Брат CPU 0) [FALLBACK HFT CORE]
3    0      0      1  1:1:1:0       <-- Физическое ядро 1 (Поток 2 / Брат CPU 1)
```
*(Обратите внимание на колонку **CORE**: у CPU 0 и CPU 2 номер Core одинаковый — `0`, а у CPU 1 и CPU 3 — `1`).*

* **Братья физ. ядра 0:** `CPU 0` и `CPU 2`
* **Братья физ. ядра 1:** `CPU 1` и `CPU 3`

#### 3. Рекомендуемая конфигурация для `c6in.xlarge` (4 vCPU / 2 физ. ядра):
* **`CPU 0`**: Обработка системных прерываний Linux (IRQ), таймеров ядра, Tokio runtime и WebSocket фида.
* **`primary_core_id = 1`**: Физическое ядро 1. Полностью чистое ядро, изолированное от системных прерываний ОС.
* **`fallback_core_id = 2`**: Физическое ядро 0 (поток 2). Полностью изолирован от физического ядра 1, на котором работает Primary!

#### 💡 Почему для решающего минта выгоднее выбрать `c6in.2xlarge`?
На инстансе `c6in.xlarge` (4 vCPU) поток Fallback вынужден делить кристалл с операционной системой на ядре 0.  
На инстансе **`c6in.2xlarge`**:
* **8 vCPU = 4 ЧЕСТНЫХ ФИЗИЧЕСКИХ ЯДРА**.
* Разница в цене: всего ~$0.54/час вместо $0.27/час (за 3 часа боевого дежурства переплата составит **~80 центов**).
* **Идеальная раскладка ядер для `c6in.2xlarge`:**
  * **Физ. ядро 0 (`CPU 0`):** ОС, фоновые демоны, сетевой стек ENA, Tokio.
  * **Физ. ядро 1 (`CPU 1`):** **100% чистый Primary HFT-поток.** Монопольный доступ ко всему L1/L2 кэшу и вычислительным конвейерам!
  * **Физ. ядро 2 (`CPU 2`):** **100% чистый Fallback HFT-поток.** Также имеет выделенный кристалл без соседей!
  * **Физ. ядра 3..7:** Свободны.

---

### 4. Пошаговый регламент: от верификации до боевого запуска

Следуйте этой 10-этапной методологии строго по порядку, чтобы гарантировать максимальную вероятность победы в FIFO-очереди секвенсора.

---

### Шаг 1: Проверка целостности и unit-тесты (`make test`, `make build`, `make setcap`)

Убедитесь, что криптографический движок, наносекундный планировщик, упаковка calldata и классификатор границ функционируют безошибочно:
```bash
make test
```
**Ожидаемый результат:**
```text
running 16 tests
test calibrate::tests::test_classify_boundary_delayed_next_second ... ok
test calibrate::tests::test_classify_boundary_exact ... ok
test calibrate::tests::test_classify_boundary_intra_second_late ... ok
test calibrate::tests::test_classify_boundary_premature ... ok
test calibrate::tests::test_classify_boundary_unresolved_when_boundary_seq_none ... ok
test calibrate::tests::test_classify_boundary_feed_missed ... ok
test calibrate::tests::test_schedule_error_calculation ... ok
test contracts::seadrop::tests::test_mint_public_selector ... ok
test contracts::seadrop::tests::test_parse_mint_transfers ... ok
test signer::tests::test_sign_eip1559_transaction ... ok
test transport::feed_decoder::tests::test_verified_message_decoding ... ok
test transport::feed_decoder::tests::test_verified_message_signature_recovery ... ok
test transport::response::tests::test_parse_chunked_http_response ... ok
test transport::response::tests::test_parse_complete_http_response ... ok
test transport::response::tests::test_parse_partial_http_response ... ok
test transport::response::tests::test_parse_json_rpc_outcome_success_and_error ... ok

test result: ok. 16 passed; 0 failed; 0 ignored; finished in 0.01s
```

Сборка оптимизированного релизного бинарника с инструкциями под текущий CPU:
```bash
make build
```

Назначение Linux capabilities для включения `SO_BUSY_POLL` (опрос сетевой карты без прерываний), прав на привязку ядер реального времени и `mlockall` без запуска от root:
```bash
make setcap
# Эквивалент: sudo setcap cap_net_admin,cap_sys_nice,cap_ipc_lock+ep ./target/release/robinhood-mint-bot
```

---

### Шаг 2: Проверка доверия секвенсора на Ethereum L1 (`make verify-l1`)

Подтвердите, что открытый ключ секвенсора Robinhood Chain авторизован на уровне смарт-контракта в основной сети Ethereum (корень криптографического доверия):
```bash
make verify-l1
# Эквивалент: ./target/release/robinhood-mint-bot verify-l1 --config config.toml
```
**Ожидаемый результат:**
```text
========================================================
⛓️ ONCHAIN ETHEREUM L1 SEQUENCER INBOX VERIFICATION
  L1 RPC URL:              https://ethereum-rpc.publicnode.com
  L1 SequencerInbox:       0xBd0D173EEb87D57A09521c24388a12789F33ba96
  Sequencer Signer:        0xDaa526086787d9DEbE1D7F3FFdb1fE50cf8687F4
========================================================
📡 Querying ISequencerInbox.isBatchPoster(0xDaa526086787d9DEbE1D7F3FFdb1fE50cf8687F4) on Ethereum L1...
--------------------------------------------------------
  Result: isBatchPoster = true
  ✅ VERIFIED: Signer is an AUTHORIZED BatchPoster in Ethereum L1 SequencerInbox!
✨ Cryptographic root of trust successfully anchored to Ethereum Mainnet.
```

---

### Шаг 3: Проверка стабильности Sequencer Feed на длинном стриме (`make stream`)

Запустите длительную сессию стрима для проверки надёжности WebSocket-канала и отсутствия реоргов/разрывов:
```bash
make stream SAMPLES=5000
# Эквивалент: ./target/release/robinhood-mint-bot calibrate stream --config config.toml --samples 5000
```
**На что обращать внимание в отчёте:**
* `Sequence Gaps Detected = 0`
* `Sequence Replays Detected = 0`
* `Invalid / Missing Signatures = 0`
* Отсутствие аварийных реконнектов и реоргов.

> ℹ️ **Важное замечание о кадэнсе:** Интервал прибытия блоков в отчёте (~0.19–0.25 мс) отражает скорость считывания пачек сообщений процессом из входящего сокет-буфера (TCP/WebSocket bursts), а не физическую скорость производства блоков секвенсором Arbitrum Nitro.

Дополнительно можно захватить и сверить фреймы с RPC:
```bash
make capture COUNT=10
make verify-feed
make reconcile
rm -f captured_feed.jsonl
```

---

### Шаг 4: Многопутевой бенчмарк Ingress Latency (`make benchmark`)

Домен секвенсора обслуживается несколькими Envoy Ingress IP (AWS Ohio). Протестируйте все доступные маршруты на серии из 1000–5000 запросов:
```bash
make benchmark SAMPLES=5000
# Эквивалент: ./target/release/robinhood-mint-bot benchmark --config config.toml --samples 5000
```
**На что обращать внимание:**
* Изучите метрики хвостовой задержки: `p50`, `p90`, `p99`, `p99.9`, `max` и `StdDev`.
* Обратите внимание: зонд `0x00` замеряет reject-path latency. Для выбора сетевого маршрута он незаменим, так как тестирует реальный TCP/TLS RTT до Envoy-шлюза.
* Выберите конкретный `IP:port`, показавший стабильно минимальный джиттер и лучший хвост задержки, и закрепите его в `config.toml`:
```toml
selected_ingress_ip = "3.141.111.43:443"
```
* Бенчмарк теперь сам печатает готовый блок `RECOMMENDED DUAL-FIRE CONFIG`: два самых быстрых Envoy IP. Второй IP закрепите как `fallback_ingress_ip`, чтобы Dual-Fire бил в два разных инстанса, а не в один:
```toml
fallback_ingress_ip = "3.141.111.87:443"
```
* **Физическая AZ важнее имени зоны.** В `us-east-2` имена `2a/2b/2c` у разных аккаунтов указывают на разные ДЦ. Сверяйте `AvailabilityZoneId` (`use2-az1/2/3`) и запускайте бенчмарк с инстанса в каждой AZ:
```bash
make az-map                 # ZoneName <-> ZoneId
./scripts/map_az.sh bench   # на самом EC2: печатает AZ ID и гоняет benchmark
```
* Для боевых машин используйте `c6in.2xlarge` с `--cpu-options CoreCount=4,ThreadsPerCore=1` (4 чистых физических ядра: 0 — ОС/фид/координатор, 1 — primary, 2 — fallback, 3 — резерв).

---

### Шаг 5: Проверка механики Target Boundary (`make probe-smoke`)

Перед масштабными замерами выполните быстрый тест с небольшим количеством проб (10 проб на дефолтные смещения):
```bash
make probe-smoke
# Эквивалент: ./target/release/robinhood-mint-bot calibrate probe --config config.toml --probes 10
```
**Цель теста:** убедиться, что классификация границ и ончейн-реконсиляция работают предсказуемо и логично:
* Слишком ранний offset $\to$ `Premature` (отклонено на ончейне до дедлайна).
* Offset около границы $\to$ `ExactTargetBoundary` (периодически фиксируется FIFO Rank #0).
* Поздний offset $\to$ `IntraSecondLate` или `DelayedNextSecond`.
* Если первая последовательность целевой секунды не была поймана в окне $\to$ `BoundaryUnresolved` (с гарантированным `target_block_matched = false`).

---

### Шаг 5b: A/B проверка Pre-Staging на Envoy (`make prestage`)

Проверяет, держит ли живой Envoy Robinhood неполную TLS 1.3 запись и даёт ли досылка последнего байта выигрыш под нагрузкой. **Ноль газа**: используется `eth_sendRawTransaction("0x00")`, который отбрасывается на RPC-слое.

```bash
make prestage PRESTAGE_LEAD=25 PRESTAGE_PAIRS=50 PRESTAGE_OFFSET=0
# Эквивалент: ./target/release/robinhood-mint-bot calibrate prestage --lead-ms 25 --pairs 50 --offset-ms 0
```

Плечи чередуются по секундам: «full record» шлёт всю TLS-запись в целевой момент, «pre-staged» отправляет всё, кроме последнего AEAD-байта, за `lead` мс, а в целевой момент досылает 1 байт. Оба плеча используют одинаковый pre-encrypted record — различие только в TCP-фрагментации.

* `p90` pre-staged ниже full на >5% и нет ошибок $\to$ вердикт `ENABLE`.
* Иначе оставьте `prestage_lead_ms = 0`.
* Положительный результат обязательно перепроверьте на своём `S*` (`--offset-ms`), а не только на границе секунды.

---

### Шаг 6: Базовая калибровка (`make calibrate`)

Запустите сетку из 7 смещений с шагом 10–20 мс по 30 проб на смещение (всего $7 \times 30 = 210$ проб) по схеме Randomized Block Design (RBD):
```bash
make calibrate OFFSETS='-30,-20,-10,0,10,20,30' PROBES=30
# Эквивалент: ./target/release/robinhood-mint-bot calibrate --config config.toml --offsets -30,-20,-10,0,10,20,30 --probes-per-offset 30
```

**Анализируйте матрицу передачи:**
* `P(Bound|Feed)`: вероятность попадания в граничный блок секунды.
* `P(Rank0|Feed)`: вероятность занять позицию #0 в фиде.
* `P(Win All)`: вероятность абсолютной победы (Accepted + Exact Boundary + Rank #0 + Receipt OK + Reconciled).
* `SchedErr(µs)`: реальная наносекундная точность планировщика.

Пример: слишком ранний offset (например, `-20` мс) даёт высокий FIFO, но промахивается мимо целевой секунды (`Premature`), а поздний (`+20` мс) попадает в секунду со 100% вероятностью, но теряет нулевой ранг (`IntraSecondLate`). Оптимум лежит в точке компромисса.

---

### Шаг 7: Узкий диапазон смещений (`make calibrate-narrow`)

Предположим, лучший результат в грубой калибровке показал диапазон около `+5...+15` мс.
Запустите подробный замер с шагом 2 мс по 50–100 проб на точку:
```bash
make calibrate-narrow
# Или со своими параметрами:
make calibrate OFFSETS='0,2,4,6,8,10,12,14,16,18,20' PROBES=100
```
Здесь уже формируется чёткий статистический пик плотности распределения с узкими доверительными интервалами.

---

### Шаг 8: Подтверждение окрестности оптимума (Fine-Tuning)

Если лидером оказался, например, offset `+8` мс, проверьте соседние значения с высокой выборкой (100–300 проб):
```bash
make calibrate OFFSETS='5,6,7,8,9,10,11' PROBES=200
```
На этом шаге подтверждается устойчивый глобальный максимум $S^*$, а итоговый файл `calibration.json` сохраняет подтверждённый профиль задержки.

---

### Шаг 9: Предполётная разведка и ончейн-симуляция (`make recon`)

Непосредственно перед запуском выполните комплексную диагностику параметров дропа:
```bash
make recon
# Эквивалент: ./target/release/robinhood-mint-bot recon --config config.toml
```
**Что проверяет `recon`:**
* `Start Time`: точный Unix-таймстамп открытия минта из смарт-контракта SeaDrop.
* `Allowed Fee Recipients`: белый список адресов комиссии SeaDrop (защита от реверта `InvalidFeeRecipient`).
* `ArbGasInfo (0x6c)`: ончейн-стоимость газа в L2 state.
* `Balance Check`: достаточность ETH на кошельке с учётом `base_fee_multiplier`.
* `Simulation`: успешная отработка симуляции через `eth_call` с ожидаемым селектором `0x13da22f2` (`NotActive()`).

---

### Шаг 10: Боевой запуск гонки (`make run`)

Когда пройдены все 9 этапов:
1. Выбран и закреплён быстрый `selected_ingress_ip`.
2. Проверен и стабилен `FeedSession`.
3. Измерена субмиллисекундная точность шедулера `SchedErr(µs)`.
4. Получен устойчивый $S^*$ в `calibration.json`.
5. Пройдена разведка и симуляция `recon`.

Запустите боевой процесс:
```bash
make run
# Эквивалент: ./target/release/robinhood-mint-bot run --config config.toml
```

**Что происходит во время старта:**
1. `mlockall`: автоматическое снятие лимита `RLIMIT_MEMLOCK` через libc и блокировка страниц памяти процесса в RAM (исключая swap/page faults).
2. Загружается `calibration.json` и проверяется совместимость IP и Chain ID.
3. Проводится pre-flight опрос контракта, подтверждение `startTime` и ончейн-симуляция.
4. Заранее компилируется и подписывается боевая EIP-1559 транзакция `mintPublic`.
5. **Раннее подключение фида на $T - 15$с**: `FeedSession` вычитывает бэклог и стартует фазовый трекер с полным циклом дрейфа (`~4с`) до целевой секунды.
6. **Безопасное ожидание (Pre-flight sleep)**: если дроп стартует более чем через 5 секунд, процесс спит в `tokio::time::sleep`, **не открывая HTTP-сокеты заранее** (защита от `idle_timeout` Envoy).
7. **Подключение сокетов на $T - 5$с**: Primary идёт в `selected_ingress_ip`, Fallback — в `fallback_ingress_ip` (если задан), с `TCP_NODELAY`, `SO_KEEPALIVE(15s)`, `TCP_QUICKACK` и ALPN `http/1.1`.
8. **Безопасный прогрев на $T - 4$с**: зонд `eth_sendRawTransaction("0x00")` и полный дренаж ответа до $T - 3$с.
9. **Pre-encryption на холодном пути**: готовый HTTP-запрос шифруется в одну TLS 1.3 запись заранее; на горячем пути — только `libc::send()`.
10. **Прогретый Dual-Fire пул воркеров на $T - 3$с**: два OS-потока на `primary_core_id` / `fallback_core_id`, опционально `SCHED_FIFO` с жёсткими дедлайнами.
11. **Фазовый freeze на $T - 300$мс**: координатор публикует `final_target_unix_ns` в `AlignedAtomicU64` и `armed`. **Спин-луп живёт внутри каждого воркера**: Core 0 больше не отсчитывает выстрел, поэтому прерывание на координаторе не задерживает оба HFT-ядра. При `prestage_lead_ms > 0` Primary-воркер сам последовательно шлёт префикс и последний байт (без `dup(fd)` и без гонок XPS).
12. **Отказоустойчивый параллельный дренаж (Stage 2)**: параллельное вычитывание ответов с обоих сокетов через `tokio::join!`, мягкая обработка безвредных дубликатов (`nonce too low: tx: N state: N+1` / `already known`) и продолжение пайплайна при успехе любого сокета.
13. Проводятся все 5 стадий сквозной верификации и отрисовывается ASCII-дашборд ончейн-результата.

---

### Фазовый трекер и Real-Time тюнинг (опционально)

**`phase_mode`** управляет замкнутым контуром по живому фиду:

| Режим | Поведение |
|---|---|
| `off` | Только статический `S*` из `calibration.json` |
| `report` (по умолчанию) | Прогнозирует `t_obs(prev block)`, печатает поправку, но стреляет по `S*` |
| `adjust` | Стреляет по `t_obs(prev block) + phase_delta_edge_ms`, если `confidence ≥ 0.60` |

`adjust` **не включится**, пока `phase_delta_edge_ms` не задан: сначала прогоните `make calibrate` и скопируйте `optimal_edge_offset_ms` из `calibration.json`. Трекер оценивает `L_eff` (лаг фида + skew часов) по чистым переходам секунды и использует верхнюю границу, чтобы никогда не округлить номер целевого блока вниз. Трекер привязывается к левой границе FIFO-окна `(B_last<T, B_T]` — стрелять сразу после `T` неоптимально, если предыдущий блок закрылся за 80 мс до `T`.

**Изоляция ядер (Linux, требует reboot):**
```bash
sudo ./scripts/apply_kernel_isolation.sh
sudo reboot
```
Скрипт пишет `isolcpus/nohz_full/rcu_nocbs` в `/etc/default/grub.d/99-hft-isolation.cfg` (не в `/etc/default/grub`, который на AWS Ubuntu перезатирается cloud-init), разводит IRQ по housekeeping-ядру и настраивает XPS TX-очередей. После reboot — `cat /proc/cmdline` и `lscpu -e`.

---

## 5. Справочник команд (Make & CLI)

Все операции поддерживают как быстрый запуск через `make`, так и прямой вызов через бинарник:

| Цель Make | Прямая команда бинарника | Описание | Основные параметры |
|---|---|---|---|
| `make build` | `cargo build --release` | Сборка бинарника с `target-cpu=native` | `RUSTFLAGS="..."` |
| `make setcap` | `sudo setcap cap_net_admin,cap_sys_nice,cap_ipc_lock+ep $(BINARY)` | Назначение Linux capabilities (`CAP_NET_ADMIN`, `CAP_SYS_NICE`, `CAP_IPC_LOCK`) | — |
| `make test` | `cargo test` | Прогон всех 36 unit-тестов | — |
| `make verify-l1` | `robinhood-mint-bot verify-l1` | Проверка авторизации секвенсора на L1 | `CONFIG=config.toml` |
| `make benchmark` | `robinhood-mint-bot benchmark` | Многопутевой бенчмарк Envoy Ingress + `RECOMMENDED` primary/fallback | `SAMPLES=5000` |
| `make az-map` | `./scripts/map_az.sh describe` | Карта `ZoneName <-> ZoneId` (физические AZ) | `AWS_REGION=us-east-2` |
| `make kernel-isolation` | `sudo ./scripts/apply_kernel_isolation.sh` | `isolcpus/nohz_full` + IRQ/XPS (нужен reboot) | `HFT_ISOLATED_CPUS=1,2` |
| `make stream` | `robinhood-mint-bot calibrate stream` | Пассивный анализ ритма фида и кадэнса | `SAMPLES=5000` |
| `make probe-smoke` | `robinhood-mint-bot calibrate probe` | Быстрый тест классификатора границ | `CONFIG=config.toml` |
| `make prestage` | `robinhood-mint-bot calibrate prestage` | Zero-gas A/B последнего байта TLS на Envoy | `PRESTAGE_LEAD=25 PRESTAGE_PAIRS=50` |
| `make prestage-smoke` | `robinhood-mint-bot calibrate prestage` | Быстрый 10-парный sanity-тест pre-staging | `PRESTAGE_LEAD=25` |
| `make calibrate` | `robinhood-mint-bot calibrate` | Активная калибровка $S^*$ (RBD) + `optimal_edge_offset_ms` | `OFFSETS="..." PROBES=30` |
| `make calibrate-narrow` | `robinhood-mint-bot calibrate` | Детальный замер узкого диапазона | `CONFIG=config.toml` |
| `make capture` | `robinhood-mint-bot capture` | Захват фреймов фида в JSONL-файл | `COUNT=20` |
| `make verify-feed` | `robinhood-mint-bot verify` | Проверка криптографических подписей ECDSA | `CAPTURE_FILE=...` |
| `make reconcile` | `robinhood-mint-bot reconcile` | Сверка блоков фида с блокчейном | `CAPTURE_FILE=...` |
| `make recon` | `robinhood-mint-bot recon` | Предполётный опрос SeaDrop и симуляция | `CONFIG=config.toml` |
| `make run` | `robinhood-mint-bot run` | Боевой запуск гонки минта | `CONFIG=config.toml` |
| `make clean` | `cargo clean` | Очистка артефактов компиляции | — |

Параметры любой команды можно посмотреть через `make help` или `--help`:
```bash
make help
./target/release/robinhood-mint-bot --help
```

---

## 6. Архитектура 5-стадийной верификации

```mermaid
sequenceDiagram
    autonumber
    participant Core1 as Primary OS Thread (Core 1)
    participant Core2 as Fallback OS Thread (Core 2)
    participant Sock1 as Primary Socket (TLS Keep-Alive)
    participant Sock2 as Fallback Socket (TLS Keep-Alive)
    participant Ingress as Sequencer Ingress (Envoy)
    participant Feed as Sequencer Feed (WebSocket)
    participant Chain as Nitro State / EVM

    Note over Core1,Core2: Наносекундный Spin-wait до Target_ns + S*_ns
    par Параллельный Dual-Fire (Разные ядра и аппаратные ENA TX-очереди)
        Core1->>Sock1: fast_write_and_flush() [Core 1]
        Sock1->>Ingress: HTTP POST eth_sendRawTransaction
    and
        Core2->>Sock2: fast_write_and_flush() [Core 2]
        Sock2->>Ingress: HTTP POST eth_sendRawTransaction
    end
    Note right of Sock1: Stage 1: Parallel Transport Submission
    Ingress-->>Sock1: HTTP 200 OK (tx_hash)
    Note left of Ingress: Stage 2: Ingress Acceptance (Failover-safe)
    Ingress->>Feed: BroadcastMessage (signatureV2)
    Feed-->>Core1: FeedObservation (Seq #, ts, FIFO Rank #0)
    Note over Feed,Core1: Stage 3: Soft Confirmation
    Ingress->>Chain: Блок включен в L2 стейт
    Chain-->>Core1: eth_getTransactionReceipt (status=1)
    Note over Chain,Core1: Stage 4: Tri-Invariant Reconciliation
    Chain-->>Core1: Transfer(from=0x0, to=minter, tokenId)
    Note over Chain,Core1: Stage 5: Ownership Confirmation
```

* **Stage 1 (Parallel Transport)**: Одновременная запись в сокеты за микросекунды на двух аппаратных ядрах без системных аллокаций.
* **Stage 2 (Ingress ACK / Failover-Safe)**: Получение подтверждения приема секвенсором (HTTP 200 с хэшем транзакции). При отказе основного сокета ответ безопасно считывается со второго.
* **Stage 3 (Sequencer Feed Soft-Confirm)**: Моментальное получение мягкого подтверждения из фида до включения в RPC. Фиксация места в блоке (нормализованный FIFO-ранг `#0`).
* **Stage 4 (Tri-Invariant Reconciliation)**: Проверка ончейн-квитанции:
  1. `rpc_block_number == feed_sequence_number`
  2. `rpc_transaction_index == feed_tx_index + 1` (с учётом системной `ArbitrumInternalTx`)
  3. `rpc_block_hash == feed_block_hash`
* **Stage 5 (ERC-721 Balance & Event Proof)**: Чтение события `Transfer` из логов квитанции и проверка увеличения баланса NFT кошелька через `IERC721.balanceOf`.

---

## 7. Часто задаваемые вопросы и Troubleshooting

### 1. Ошибка `INSUFFICIENT FUNDS`
```text
💰 WALLET BALANCE CHECK:
  ❌ INSUFFICIENT FUNDS: Wallet needs at least 0.000063 ETH
```
* **Причина:** На кошельке недостаточно ETH для оплаты газа (`gas_limit * max_fee_per_gas`).
* **Решение:** Пополните кошелёк в сети Robinhood Chain через официальный мост.

### 2. Симуляция завершается с ошибкой `0x13da22f2`
```text
ℹ️ Simulation reverted as expected: execution reverted: 0x13da22f2...
```
* **Причина:** Это селектор ошибки `NotActive()` смарт-контракта SeaDrop.
* **Пояснение:** Это **абсолютно нормальное** поведение до момента наступления времени `startTime`. Оно доказывает, что calldata упакована корректно, контракт доступен, и транзакция доходит до логики SeaDrop.

### 3. Сообщение `Poisoned socket reconnected`
```text
❌ Ingress read error/timeout. Marking connection poisoned, reconnecting...
🔄 Successfully reconnected fresh Keep-Alive TLS socket...
```
* **Причина:** Защитный механизм бота. Если секвенсор разорвал TCP-соединение по таймауту простоя или пришёл неполный HTTP-ответ, бот не отправляет следующие данные в повреждённый стрим, а автоматически переподключает чистый TLS-сокет.

### 4. Настройка ядер CPU на macOS
На macOS привязка потока к ядру носит рекомендательный характер из-за особенностей планировщика Darwin. Для максимально строгого real-time пиннинга (`core_affinity`) используйте выделенный сервер на Linux (Ubuntu 22.04 LTS).

### 5. Ошибки HTTP 403 Forbidden / Отклонение запросов AWS WAF
* **Причина:** Envoy Ingress и CloudFront/WAF секвенсора блокируют подозрительные бот-заголовки User-Agent.
* **Решение:** В бот встроен встроенный заголовок реального современного браузера Google Chrome (`Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 ... Chrome/133.0.0.0 Safari/537.36`), благодаря чему все вызовы `eth_sendRawTransaction` и бенчмарки неотличимы от трафика реальных пользователей веб-интерфейса.

### 6. Конфликт потоков и джиттер спин-лока при Hyper-Threading
* **Симптом:** При калибровке или запуске наблюдаются внезапные скачки задержки в десятки микросекунд при включенном `enable_dual_fire = true`.
* **Причина:** `primary_core_id` и `fallback_core_id` случайно назначены на потоки-братья (Thread Siblings) одного физического ядра (например, CPU 1 и CPU 3 при парной нумерации). Во время одновременного `spin_loop()` оба потока конкурируют за одни и те же ALU и кэш L1/L2.
* **Решение:** Выполните `lscpu -e` и убедитесь, что в колонке `CORE` значения для `primary_core_id` и `fallback_core_id` различаются. На `c6in.xlarge` используйте `primary_core_id = 1` и `fallback_core_id = 2`. На `c6in.2xlarge` используйте `primary_core_id = 1` и `fallback_core_id = 2`.

---

## Лицензия
MIT License. Предназначено для высокочастотного взаимодействия с открытыми смарт-контрактами SeaDrop.
