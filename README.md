# Control Plane

Control Plane управляет расчётом портфеля от запроса с `snapshot_id` до записи результатов в БД cashflow-воркера. PostgreSQL хранит состояние запусков, батчей и задач на отправку. Через JetStream Control Plane отправляет задачи cashflow-воркеру и получает подтверждения записи результатов. Внешний проект проверяет готовность через HTTP и читает результаты из БД воркера.

## Состояния и батчи

Запуск проходит `waiting → preparing → running → succeeded`. После исчерпания попыток он переходит в `failed`, после отмены — в `canceled`. Если в подготовленном Parquet нет принятых сделок, запуск завершается с ошибкой.

Control Plane читает метаданные закреплённой ревизии Parquet в S3 и делит снимок на батчи по границам групп строк.

При подготовке Control Plane запрашивает Parquet с кривыми у сервиса кривых и загружает его в S3. После этого он ставит по одной cashflow-задаче на батч с общей для всего запуска ссылкой `curves_uri`. Cashflow-воркер рассчитывает денежные потоки и PV и публикует `success` после записи результатов **всего батча**. Батч переходит из `cashflow` в `done`. После подтверждения последнего батча запуск переходит в `succeeded` и получает `results_ready=true`.

`cp_runs` хранит состояния запусков, `cp_batches` — состояния батчей, `cp_tasks` — задачи и состояния доставки (`pending → publishing → sent → done`). Обработка события, обновление батча и постановка следующей задачи происходят в одной транзакции. Отправитель выбирает задачи из PostgreSQL с `FOR UPDATE SKIP LOCKED`. При перезапуске работа возобновляется по сохранённым записям.

## HTTP

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/v1/runs` | Запустить расчёт по `snapshot_id` |
| GET | `/v1/runs?snapshot_id=<id>` | Найти запуск и его `run_id` по идентификатору снапшота |
| GET | `/v1/runs/{run_id}` | Проверить состояние и готовность результатов |
| GET | `/v1/runs/{run_id}/batches` | Получить состояния батчей и их `batch_id` |
| POST | `/v1/runs/{run_id}/cancel` | Прекратить дальнейшее продвижение запуска |
| GET | `/healthz` | Проверить доступность HTTP-сервера |
| GET | `/readyz` | Проверить доступность PostgreSQL и NATS |

### Запуск расчёта

Для предварительной регистрации вызовите `POST /v1/runs` с телом `{"snapshot_id":"ab12"}`. Без отчётной даты запуск ждёт уведомления Data Prep. Для запуска по уже готовому Parquet передайте дату и URI.

```json
{
  "snapshot_id": "ab12",
  "portfolio_id": "portfolio-1",
  "report_dttm": "2026-11-16",
  "prepared_uri": "s3://curated/source=core_banking/ingest_date=2026-11-16/snapshot_id=ab12/deals.parquet",
  "engine_version": "v2.1"
}
```

По умолчанию `portfolio_id` равен идентификатору снимка. При несовпадении даты сервис вернёт 409. Воркер проверяет версию движка. Адрес кривых определяет Control Plane.


### Получение готовых расчётов внешним проектом

1. Возьмите `snapshot_id` из источника поставки и вызовите `GET /v1/runs?snapshot_id=ab12`, чтобы получить `run_id`. Запрос возвращает `400` при отсутствующем или некорректном `snapshot_id`, `404` для незарегистрированного запуска и `200` для найденного запуска независимо от его состояния. Запрос только читает данные.
2. Опрашивайте `GET /v1/runs/{run_id}`. `state` показывает стадию запуска, а `results_ready` показывает готовность результатов. Флаг `prepared` относится к готовности входного Parquet. При `failed` или `canceled` опрос можно прекратить. У старого запуска `succeeded` может сочетаться с `results_ready=false`.
3. При `results_ready=true` читайте результаты по `run_id`. Результаты доступны через представления `worker_results.accepted_cashflow` и `worker_results.accepted_pv` в общей БД. Маршрут `GET /v1/runs/{run_id}/batches` возвращает идентификаторы попыток и диапазоны групп строк.

Оба запроса о запуске возвращают один и тот же формат ответа. После завершения ключевые поля выглядят так.

```json
{
  "run_id": "080d7600-8a5e-4356-8b91-9f97b292716b",
  "snapshot_id": "ab12",
  "state": "succeeded",
  "results_ready": true,
  "total_deals": 12000,
  "total_batches": 2
}
```

## API кривых

| Переменная окружения | Назначение | Локальное значение |
|---|---|---|
| `CURVES_BASE_URL` | Адрес сервиса кривых | `http://localhost:8090`, из Compose — `http://host.docker.internal:8090` |
| `CURVES_PATH` | Путь GET-ручки | `/api/v1/curves` |

Эквивалентные поля YAML — `curves.base_url` и `curves.path`. В Compose значения можно задать в `.env` или окружении. Для подключения к командному сервису укажите его фактический адрес в `CURVES_BASE_URL`.

Control Plane запрашивает `GET /api/v1/curves?format=parquet&snapshot_date=2026-11-28`. Дата берётся из `report_dttm`. Успешный ответ содержит бинарный Parquet с `Content-Type: application/octet-stream`.

| Колонка | Тип | Значение |
|---|---|---|
| `bucket_id` | `int32` | Номер бакета от 1 до 19 |
| `tenor_years` | `float32` | Срок бакета в годах |
| `scenario_code` | `string` | `base`, `parallel_up`, `parallel_down`, `steepener`, `flattener`, `short_up`, `short_down` |
| `df` | `float64` | Дисконт-фактор в масштабе 100 |

Control Plane проверяет схему и наличие ровно одной строки для каждой из 133 пар «бакет × сценарий». При ошибке HTTP, Parquet или загрузки в S3 подготовка повторяется в пределах `RUN_MAX_ATTEMPTS`. Задачи появляются в JetStream после успешной загрузки кривых.

### Локальный Python-мок

```powershell
py -m pip install -r tools/curves_mock/requirements.txt
py tools/curves_mock/server.py
```

Для доступа из Docker Compose запустите мок с `--host 0.0.0.0`. Параметры `--port` и `--path` позволяют поменять порт и ручку. Мок отдаёт 133 синтетические строки по сетке бакетов BCBS 368 для любой корректной даты. [Таблица бакетов BCBS](https://www.bis.org/committees/bcbs/basel-framework/standard/srp/31/inforce/2019-12-15/published/2019-12-15)

```powershell
curl.exe "http://localhost:8090/api/v1/curves?format=parquet&snapshot_date=2026-11-28" --output curves.parquet
```

## Соглашение о S3

Если `prepared_uri` задан, Control Plane использует этот путь. Если параметр пропущен, поиск зависит от настроек S3.

1. Если задан `s3.prepared_key`, сервис подставляет `{snapshot_id}`. Пример ключа — `snapshots/{snapshot_id}/deals.parquet`.
2. Если `prepared_key` пуст, сервис ищет один объект под `s3.prepared_prefix`, заканчивающийся на `/snapshot_id=<id>/deals.parquet`. Если совпадений несколько, передайте явный `prepared_uri`.


Кривые хранятся в `s3://curated/curve_snapshots/run_id=<run_id>/plan=<token>/curves.parquet`. Тот же `curves_uri` используется во всех батчах и повторах задач одного запуска. Cashflow-воркеру нужен доступ на чтение к этому объекту, подготовленным сделкам и спискам ID.

## Протокол JetStream

[Protobuf v3](contracts/zimmes/cashflow/v3/cashflow.proto) задаёт два типа сообщений.
Control Plane публикует `Task` в `calc.cashflow.v3.tasks` и принимает
`WorkerEvent` в `calc.cashflow.v3.events`. Сообщение содержит `task_id`
и один из вариантов `progress`, `success`, `failure`.

Control Plane по `task_id` находит запуск и батч. Повторные события и события для устаревших задач не продвигают запуск. Воркеру следует писать результаты идемпотентно, поскольку задача может прийти повторно. Если несколько попыток выполняются одновременно, запись в БД воркера должна защищать принятый результат от перезаписи устаревшей попыткой.

После отправки действует `RUN_QUEUE_TTL` (30 минут). Событие `progress` с нулём обработанных сделок открывает окно исполнения длиной два `RUN_LEASE_TTL`. Только рост `processed_deals` у этого task_id продлевает окно. JetStream InProgress обслуживает отдельный таймер. При истечении попытки создаётся новый task_id в пределах max_attempts. Коды invalid_input и deal_too_large завершают прогон сразу. Проверку сроков выполняет PostgreSQL. Планирование источника и доставка работают в независимых циклах.

Control Plane подтверждает обработку события после коммита в своей БД. Временные ошибки приводят к NAK с задержкой. Некорректные события терминируются и логируются. Отмена прекращает новые переходы и отправки. Уже запущенный воркер может завершить работу, его позднее событие не продвигает отменённый запуск.

Задача задаёт диапазон групп полями `first_row_group`, `row_group_count`
и число сделок `deal_count`. Объекты `source` и `curves` содержат URI и
как минимум одно из полей `version_id`, `etag`.

Воркер сохраняет cashflow, PV и запись в `worker_results.completed_attempts` одним коммитом. Затем он публикует `success` и подтверждает задачу после подтверждения публикации от JetStream. Для `failure` обязательны `code` и `message`. Control Plane проверяет текущую попытку и число строк в маркере, фиксирует указатель в `public.cp_accepted_attempts` и обновляет состояние батча в одной транзакции. При отсутствии маркера событие возвращается в очередь. Просроченная попытка не меняет указатель после выдачи новой попытки.

SQL хранится в `infrastructure/migrations/control-plane`. Для тестов с PostgreSQL и локального Compose по умолчанию нужен соседний каталог `../infrastructure`. Другой абсолютный путь к SQL задаётся через `CP_MIGRATIONS_DIR`. CI получает только этот каталог из `<owner>/infrastructure`. Имя репозитория можно изменить переменной `INFRA_REPOSITORY`, для приватного репозитория требуется секрет `ZIMMES_REPO_READ_TOKEN`.

Перед запуском примените миграции Control Plane до `0005_task_progress.sql`. Примените миграцию воркера к той же PostgreSQL и выдайте Control Plane доступ на чтение `worker_results.completed_attempts`. Потребители читают представления после `results_ready=true`.

## Уведомления о готовности снимка по gRPC

Локальная копия контракта — [snapshot.proto](contracts/zimmes/snapshots/v1/snapshot.proto).
Метод `zimmes.snapshots.v1.SnapshotService/NotifyPrepared` возвращает
`run_id` после сохранения уведомления. Повтор с тем же снимком и метаданными
идемпотентен. Невалидный запрос возвращает `InvalidArgument`, конфликт
с сохранёнными данными — `FailedPrecondition`. Уведомления принимает только gRPC.

По умолчанию сервер слушает `127.0.0.1:9090`. Переменная `GRPC_ADDRESS`
задаёт адрес привязки. Соединение без TLS и аутентификации предназначено
только для доверенной сети. Обновляйте сервер до переключения клиента.

Схемы и генератор хранятся в `infrastructure/contracts`. После изменения
схемы выполните `make contracts` в Infrastructure. Для автономной сборки
этот репозиторий содержит нужные схемы и сгенерированный Go-код.
