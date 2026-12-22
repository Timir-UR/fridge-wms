# FridgeWMS

Telegram-бот для учёта продуктов в холодильнике и морозильнике. Показывает остатки и ближайшие сроки годности, переносит продукты между хранилищами и считает списания по товарам и дням.

```text
/add 0 | Яйца | 6
/consume 0 | Яйца | 2
```

Ответ бота после списания

```text
Списано: Яйца — 2
Осталось: 4
```

## Как устроено списание

```mermaid
flowchart TD
    TG[Telegram] --> Bot["bot.py · aiogram"]
    Bot --> Router["ShardRouter"]
    Router --> F[("PostgreSQL · холодильник")]
    Router --> Z[("PostgreSQL · морозильник")]
    F -->|outbox_events| S["outbox_sender.py"]
    Z -->|outbox_events| S
    S --> X{"RabbitMQ · fanout<br/>fridgewms.consumed"}
    X -->|fridgewms.events| M["worker.py"]
    X -->|fridgewms.clickhouse| C["clickhouse_worker.py"]
    M --> Mongo[(MongoDB)]
    C --> CH[(ClickHouse)]
    Mongo -->|/stats| Bot
    CH -->|/stats_daily| Bot
```

1. [Бот](bot.py) разбирает команду. Хранилище `0` соответствует холодильнику, `1` — морозильнику. У каждого своя база PostgreSQL и своя нумерация продуктов.
2. [Функция списания](products.py) уменьшает остаток и сохраняет событие `product.consumed` в `outbox_events` в одной транзакции. При нехватке товара остаток не меняется. При нулевом остатке запись товара удаляется.
3. [Отправщик](outbox_sender.py) выбирает события с пустым `sent_at` через `FOR UPDATE SKIP LOCKED`. После подтверждения публикации от RabbitMQ он заполняет `sent_at`. Между обходами двух баз проходит две секунды.
4. RabbitMQ направляет копию события в каждую из двух очередей. Каждый воркер подтверждает получение после записи в свою базу. Поэтому остаток меняется сразу, а отчёты могут обновиться чуть позже.

Если отправщик завершится между публикацией и сохранением `sent_at`, одно событие может прийти дважды. [Воркер MongoDB](worker.py) использует `event_id` в качестве `_id` и записывает документ через `$setOnInsert` с `upsert=True`. [Воркер ClickHouse](clickhouse_worker.py) может вставить обе копии. Запрос `/stats_daily` сначала группирует строки по `event_id`, затем суммирует количество по дням. Предполагается, что у копий одного события одинаковые время и количество.

## Запуск в Windows PowerShell

Понадобятся Python 3.12, Git, Docker Desktop с Docker Compose и токен от [BotFather](https://t.me/BotFather). Бот запускается на компьютере, базы, RabbitMQ и три фоновых процесса работают в Docker.

### 1. Подготовьте окружение

```powershell
git clone https://github.com/Timir-UR/fridge-wms.git
Set-Location fridge-wms
py -3.12 -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements.txt
Copy-Item .env.example .env
```

В локальном `.env` заполните `BOT_TOKEN`, `DB_PASSWORD`, `RABBITMQ_PASSWORD` и `CLICKHOUSE_PASSWORD`. Для каждой службы задайте свой пароль. Команды ниже рассчитаны на имена пользователей, базы и порты из [.env.example](.env.example). Файл `.env` исключён из Git и сборки образа.

Все пользователи одного бота видят общие запасы и могут их менять. Используйте отдельного бота для доверенного круга пользователей.

### 2. Запустите сервисы и дождитесь готовности

```powershell
docker compose config --quiet
docker compose up -d postgres_fridge postgres_freezer
docker compose up -d mongodb
docker compose up -d rabbitmq clickhouse
```

Проверьте подключения. При первом запуске сервисы могут ещё загружаться. Повторите проверку, если видите `Connection refused`.

```powershell
docker compose exec -T postgres_fridge pg_isready -U fridge -d fridge_wms
docker compose exec -T postgres_freezer pg_isready -U fridge -d fridge_wms
docker compose exec -T mongodb mongosh --quiet --eval 'db.adminCommand({ ping: 1 })'
docker compose exec -T rabbitmq rabbitmq-diagnostics -q ping
docker compose exec -T clickhouse clickhouse-client --query "SELECT 1"
```

### 3. Создайте таблицы PostgreSQL вручную

Выполните этот блок **один раз для пустых баз**. У каждого контейнера своя база `fridge_wms`. Каждый SQL-файл применяется к обеим базам. Если команда завершилась ошибкой, остановитесь и проверьте её вывод.

```powershell
Get-Content -Raw .\schema.sql |
    docker compose exec -T postgres_fridge psql -U fridge -d fridge_wms -v ON_ERROR_STOP=1
Get-Content -Raw .\schema.sql |
    docker compose exec -T postgres_freezer psql -U fridge -d fridge_wms -v ON_ERROR_STOP=1

Get-Content -Raw .\consume_requests.sql |
    docker compose exec -T postgres_fridge psql -U fridge -d fridge_wms -v ON_ERROR_STOP=1
Get-Content -Raw .\consume_requests.sql |
    docker compose exec -T postgres_freezer psql -U fridge -d fridge_wms -v ON_ERROR_STOP=1

Get-Content -Raw .\transfers.sql |
    docker compose exec -T postgres_fridge psql -U fridge -d fridge_wms -v ON_ERROR_STOP=1
Get-Content -Raw .\transfers.sql |
    docker compose exec -T postgres_freezer psql -U fridge -d fridge_wms -v ON_ERROR_STOP=1

Get-Content -Raw .\transfer_destination.sql |
    docker compose exec -T postgres_fridge psql -U fridge -d fridge_wms -v ON_ERROR_STOP=1
Get-Content -Raw .\transfer_destination.sql |
    docker compose exec -T postgres_freezer psql -U fridge -d fridge_wms -v ON_ERROR_STOP=1

Get-Content -Raw .\outbox_events.sql |
    docker compose exec -T postgres_fridge psql -U fridge -d fridge_wms -v ON_ERROR_STOP=1
Get-Content -Raw .\outbox_events.sql |
    docker compose exec -T postgres_freezer psql -U fridge -d fridge_wms -v ON_ERROR_STOP=1
```

| Файл | Что создаёт |
| --- | --- |
| [schema.sql](schema.sql) | Таблицу `products` с названием, остатком и сроком годности |
| [consume_requests.sql](consume_requests.sql) | Таблицу `consume_requests` с ключом запроса и результатом списания по кнопке |
| [transfers.sql](transfers.sql) | Журнал перемещений `transfers` со статусами `pending` и `completed` |
| [transfer_destination.sql](transfer_destination.sql) | Уникальное поле `source_transfer_id` в `products` для защиты от повторной доставки товара |
| [outbox_events.sql](outbox_events.sql) | Таблицу `outbox_events` с данными события и временем отправки |

Посмотрите список таблиц. В каждом хранилище их должно быть четыре.

```powershell
docker compose exec -T postgres_fridge psql -U fridge -d fridge_wms -c '\dt'
docker compose exec -T postgres_freezer psql -U fridge -d fridge_wms -c '\dt'
```

### 4. Создайте таблицу ClickHouse вручную

Используйте существующую базу `default`. Скопируйте блок целиком, включая строки с `@'` и `'@`.

```powershell
$sql = @'
CREATE TABLE IF NOT EXISTS default.consumption_events
(
    event_id UUID,
    product_name String,
    occurred_at DateTime64(3, 'UTC'),
    quantity UInt32
)
ENGINE = MergeTree()
ORDER BY occurred_at;
'@

docker compose exec -T clickhouse clickhouse-client --query $sql
docker compose exec -T clickhouse clickhouse-client --query "DESCRIBE TABLE default.consumption_events"
```

`MergeTree` сортирует строки внутри каждой части по времени события. Значение `DateTime64(3, 'UTC')` хранит время с точностью до миллисекунд.

MongoDB создаст базу `fridge_wms` и коллекцию `consumption_history` при первой записи воркера.

### 5. Запустите обработчики и бота

Три фоновых процесса используют один образ. Соберите его один раз и запустите все три сервиса.

```powershell
docker compose build worker
docker compose up -d --no-build worker outbox_sender clickhouse_worker
docker compose ps
.\venv\Scripts\python.exe bot.py
```

В PyCharm можно запустить [bot.py](bot.py) с интерпретатором из `venv`. Оставьте запущенным один экземпляр бота на токен.

## Команды в Telegram

Отправляйте каждую команду отдельным сообщением. Для названий с пробелами используйте тот же разделитель `|`. Если у нескольких партий совпадает название, бот предложит выбрать запись кнопкой.

| Пример | Результат |
| --- | --- |
| `/start` | Приветствие |
| `/add 0 \| Молоко \| 2 \| 2027-03-15` | Добавляет две упаковки в холодильник. Дату можно опустить |
| `/products 0` | Показывает холодильник. Без номера бот также выберет холодильник |
| `/products 1` | Показывает морозильник |
| `/expiring 0` | Выбирает продукты со сроком годности от сегодня до даты через три дня включительно |
| `/move 0 \| Молоко \| 1` | Переносит одну упаковку из холодильника в морозильник. Номер указывает источник |
| `/consume 1 \| Молоко \| 1` | Списывает одну упаковку из морозильника |
| `/stats` | Суммирует списания по названиям продуктов за текущий месяц в UTC из MongoDB |
| `/stats_daily` | Суммирует списания за каждый день в UTC за всю историю из ClickHouse |

Оба отчёта объединяют хранилища. На пустой базе после примера с яйцами в начале страницы `/products 0` покажет 4 яйца, `/stats` покажет 2 списанных яйца, а `/stats_daily` покажет 2 единицы за день.

### Проверка доставки

Откройте второй терминал в папке проекта. В логах обоих воркеров найдите один и тот же `event_id`.

```powershell
docker compose logs --tail 20 outbox_sender worker clickhouse_worker
docker compose exec -T mongodb mongosh fridge_wms --quiet --eval 'db.consumption_history.findOne()'
docker compose exec -T clickhouse clickhouse-client --query "SELECT * FROM default.consumption_events ORDER BY occurred_at DESC LIMIT 5"
```

## Повторный запуск

Остановите бота через `Ctrl+C`, затем выполните `docker compose stop`. Если контейнеры и тома сохранены, для следующего запуска достаточно двух команд. Дождитесь готовности сервисов перед запуском Python.

```powershell
docker compose start
.\venv\Scripts\python.exe bot.py
```

После изменения кода воркеров повторите сборку и запуск из шага 5. SQL-файлы PostgreSQL повторно применять не нужно.

## Интеграционные тесты

В [test_products.py](test_products.py) два сценария для PostgreSQL.

| Тест | Что проверяет |
| --- | --- |
| `test_duplicate_consumption` | Два конкурентных запроса с одним `request_key` приводят к одному списанию. Из пяти единиц остаётся четыре. |
| `test_transfer_recovery` | Товар уже в морозильнике, а в холодильнике перенос ещё помечен как `pending`. Обратный перенос завершает первый. Повтор старой доставки оставляет две единицы в холодильнике и ни одной в морозильнике. |

Подготовьте `venv` и `.env` по шагу 1. Установите тестовые зависимости и запустите оба сервера PostgreSQL. Для тестов не требуется запускать Telegram-бота или воркеры.

```powershell
.\venv\Scripts\python.exe -m pip install pytest==9.2.0 pytest-asyncio==1.5.0
docker compose up -d postgres_fridge postgres_freezer
docker compose exec -T postgres_fridge pg_isready -U fridge -d postgres
docker compose exec -T postgres_freezer pg_isready -U fridge -d postgres
```

Когда оба сервера ответят `accepting connections`, запустите тесты из корня проекта.

```powershell
.\venv\Scripts\python.exe -m pytest -v test_products.py
```

Ожидаемый результат при успешном запуске обоих тестов — `2 passed`.

[Фикстуры](conftest.py) используют адрес и порты из `.env`. Пользователю PostgreSQL нужно право создавать базы данных. За одну сессию pytest создаёт две временные базы с уникальными именами и сам формирует в них таблицы. Для каждого теста открываются новые пулы подключений. После теста фикстура очищает временные таблицы через `TRUNCATE ... RESTART IDENTITY`, а при завершении сессии удаляет обе временные базы. Данные в `fridge_wms` тесты не изменяют.
