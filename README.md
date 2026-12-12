# Control Plane

Control Plane управляет расчётом портфеля от запроса с `snapshot_id` до записи результатов в БД cashflow-воркера. PostgreSQL хранит состояние запусков, батчей и задач на отправку. Через JetStream Control Plane отправляет задачи cashflow-воркеру и получает подтверждения записи результатов. Внешний проект проверяет готовность через HTTP и читает результаты из БД воркера.

## Состояния и батчи

Запуск проходит `waiting → preparing → running → succeeded`. После исчерпания попыток он переходит в `failed`, после отмены — в `canceled`. Если в подготовленном Parquet нет принятых сделок, запуск завершается с ошибкой.

После запроса на расчёт Control Plane находит подготовленный Parquet в S3. В существующем протоколе он читает `deal_id` и формирует батчи фиксированного размера. В v2 он читает метаданные Parquet закреплённой ревизии и группирует смежные row groups. Параметр `run.batch_size` (`RUN_BATCH_SIZE`) по умолчанию равен `10000`. Для v2 это целевое число строк, которое может превысить одна группа. Параметр `run.max_batches` задаёт верхний предел количества батчей на запуск.

При подготовке Control Plane запрашивает Parquet с кривыми у сервиса кривых и загружает его в S3. После этого он ставит по одной cashflow-задаче на батч с общей для всего запуска ссылкой `curves_uri`. Cashflow-воркер рассчитывает денежные потоки и PV и публикует `success` после записи результатов **всего батча**. Батч переходит из `cashflow` в `done`. После подтверждения последнего батча запуск переходит в `succeeded` и получает `results_ready=true`.

`cp_runs` хранит состояния запусков, `cp_batches` — состояния батчей, `cp_tasks` — задачи и состояния доставки (`pending → publishing → sent → done`). Обработка события, обновление батча и постановка следующей задачи происходят в одной транзакции. Отправитель выбирает задачи из PostgreSQL с `FOR UPDATE SKIP LOCKED`. При перезапуске работа возобновляется по сохранённым записям.

## HTTP

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/v1/runs` | Запустить расчёт по `snapshot_id` |
| POST | `/snapshots/prepared` | Принять уведомление Data Prep о готовности Parquet и запустить расчёт |
| GET | `/v1/runs?snapshot_id=<id>` | Найти запуск и его `run_id` по идентификатору снапшота |
| GET | `/v1/runs/{run_id}` | Проверить состояние и готовность результатов |
| GET | `/v1/runs/{run_id}/batches` | Получить состояния батчей и их `batch_id` |
| POST | `/v1/runs/{run_id}/cancel` | Прекратить дальнейшее продвижение запуска |
| GET | `/healthz` | Проверить доступность HTTP-сервера |
| GET | `/readyz` | Проверить доступность PostgreSQL и NATS |

### Запуск расчёта

Для запуска достаточно одного `POST /v1/runs` с телом `{"snapshot_id":"ab12"}`. HTTP-ответ содержит `run_id`. Control Plane в фоне находит подготовленные сделки в S3, формирует батчи и загружает кривые. Если запрос пришёл до публикации Parquet, запуск ждёт объект или callback Data Prep.

```json
{
  "snapshot_id": "ab12",
  "portfolio_id": "portfolio-1",
  "report_dttm": "2026-11-16",
  "prepared_uri": "s3://curated/source=core_banking/ingest_date=2026-11-16/snapshot_id=ab12/deals.parquet",
  "engine_version": "agreed-engine-version"
}
```

Обязателен только `snapshot_id`. По умолчанию `portfolio_id` равен идентификатору снапшота, а `RUN_DEFAULT_REPORT_DTTM` применяется только для legacy. В v2 регистрация без даты ждёт callback с явной датой. Несогласованная дата возвращает 409. Для пустого снимка передают `empty_snapshot=true` и URI. `prepared_uri` задаёт точный путь к входному Parquet. `engine_version` передаётся воркеру, если задан. Устаревшее поле `curves_uri` во входном JSON принимается для совместимости и игнорируется. В ответе `curves_uri` содержит адрес файла, который сохранил Control Plane.

Data Prep вызывает `POST /snapshots/prepared` после загрузки подготовленного объекта и передаёт `snapshot_id`, `prepared_uri` и доступные координаты ревизии `source_version_id` и `source_etag`. Запрос с одним `snapshot_id` тоже принимается. Control Plane сверяет переданные координаты с данными S3 перед чтением. Повтор для того же снапшота и ревизии возвращает тот же `run_id`. Попытка изменить сохранённую ревизию получает HTTP 409. Для нового пересчёта нужен новый `snapshot_id`.

### Получение готовых расчётов внешним проектом

1. Возьмите `snapshot_id` из источника поставки и вызовите `GET /v1/runs?snapshot_id=ab12`, чтобы получить `run_id`. Запрос возвращает `400` при отсутствующем или некорректном `snapshot_id`, `404` для незарегистрированного запуска и `200` для найденного запуска независимо от его состояния. Запрос только читает данные.
2. Опрашивайте `GET /v1/runs/{run_id}`. `state` показывает стадию запуска, а `results_ready` показывает готовность результатов. Флаг `prepared` относится к готовности входного Parquet. При `failed` или `canceled` опрос можно прекратить. У старого запуска `succeeded` может сочетаться с `results_ready=false`.
3. При `results_ready=true` читайте результаты по `run_id`. Результаты v2 доступны через представления `worker_results.accepted_cashflow` и `worker_results.accepted_pv` в общей БД. Для исторических запусков используйте хранилище той версии воркера, которая выполнила расчёт. Маршрут `GET /v1/runs/{run_id}/batches` возвращает идентификаторы батча и попытки, а также `deal_ids_link` для исторического протокола или диапазон групп для v2.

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

Control Plane запрашивает `GET /api/v1/curves?format=parquet&snapshot_date=2026-11-28`. Дата берётся из `report_dttm`. Для legacy при значении-заглушке `1970-01-01` Control Plane опускает `snapshot_date` и получает актуальные кривые. Успешный ответ содержит бинарный Parquet с `Content-Type: application/octet-stream`.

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

Для исторического протокола Control Plane сохраняет списки сделок по пути `s3://artifacts/runs/<run_id>/plans/<token>/batches/seq=<n>/ids.parquet`. В файле одна колонка `deal_id: int64`. Для разных попыток планирования используются разные префиксы. При планировании v2 сервис делает условные Range GET для заголовка и footer. Поддерживаются файлы с footer до 64 МиБ.

Кривые хранятся в `s3://curated/curve_snapshots/run_id=<run_id>/plan=<token>/curves.parquet`. Тот же `curves_uri` используется во всех батчах и повторах задач одного запуска. Cashflow-воркеру нужен доступ на чтение к этому объекту, подготовленным сделкам и спискам ID.

## Протокол JetStream

По умолчанию используется stream `CONTROL_PLANE` и префикс subject `calc`. Имена настраиваются в `nats.stream` и `nats.prefix`.

| Сервис | Control Plane публикует | Control Plane принимает |
|---|---|---|
| Cashflow-воркер | `calc.cashflow.tasks` | `calc.cashflow.events` |
| Cashflow-воркер v2 | `calc.cashflow.v2.tasks` | `calc.cashflow.v2.events` |

Параметр `run.contract_v2` (`RUN_CONTRACT_V2`) выбирает протокол для новых запусков и по умолчанию равен `false`. Версия сохраняется при регистрации запуска и применяется во всех попытках. Control Plane принимает события на обоих subjects независимо от значения параметра.

Задача на `calc.cashflow.tasks` содержит поля из таблицы.

| Поле | Содержание |
|---|---|
| `task_id` | UUID задачи, уникальный для попытки. Воркер возвращает его в событии |
| `run_id`, `batch_id` | UUID запуска и батча. По ним воркер и внешний проект сопоставляют результат с расчётом |
| `snapshot_id` | Идентификатор снапшота Data Prep |
| `stage`, `attempt` | `cashflow` и номер попытки |
| `portfolio_id`, `report_dttm` | Портфель и отчётная дата |
| `source_uri`, `deal_ids_link` | S3 URI исходного Parquet и Parquet со списком `deal_id` этого батча |
| `source_version_id`, `source_etag` | Версия исходного объекта и ETag, если доступны. Закрепляют чтение входного объекта |
| `curves_uri` | S3 URI Parquet с кривыми для запуска |
| `engine_version` | Версия движка, если задана |

Воркер публикует `success` на `calc.cashflow.events` после коммита результатов всего батча в БД. Нативный обработчик задач со списками ID передаёт `database_result=true`. В этом случае перед завершением батча проверяются маркер и число сделок, а указатель попытки публикуется в той же транзакции. Непустой `output_links` означает событие прежнего протокола и отклоняется.

```json
{
  "task_id": "6ad15771-aa66-4184-b7c9-6f868d225e9d",
  "status": "success"
}
```

Событие ошибки публикуется на тот же subject `calc.cashflow.events`.

```json
{
  "task_id": "6ad15771-aa66-4184-b7c9-6f868d225e9d",
  "status": "error",
  "error": "описание ошибки"
}
```

Control Plane по `task_id` находит запуск и батч. Повторные события и события для устаревших задач не продвигают запуск. Воркеру следует писать результаты идемпотентно, поскольку задача может прийти повторно. Если несколько попыток выполняются одновременно, запись в БД воркера должна защищать принятый результат от перезаписи устаревшей попыткой.

Для v2 после отправки действует `RUN_QUEUE_TTL` (30 минут). Событие `progress` с нулём обработанных сделок открывает окно исполнения длиной два `RUN_LEASE_TTL`. Только рост `processed_deals` у этого task_id продлевает окно. JetStream InProgress обслуживает отдельный таймер. При истечении попытки создаётся новый task_id в пределах max_attempts. Коды invalid_input и deal_too_large завершают прогон сразу. Проверку сроков выполняет PostgreSQL. Планирование источника и доставка работают в независимых циклах.

Control Plane подтверждает обработку события после коммита в своей БД. Временные ошибки приводят к NAK с задержкой. Некорректные события терминируются и логируются. Отмена прекращает новые переходы и отправки. Уже запущенный воркер может завершить работу, его позднее событие не продвигает отменённый запуск.

### Контракт v2

Задача v2 содержит `contract_version: 2` и описывает диапазон групп через `first_row_group` (нумерация с нуля), `row_group_count` и точное число строк `deal_count`. Источник закреплён через `source_uri`, `source_size_bytes` и минимум одно из полей `source_version_id` и `source_etag`. Кривые закреплены через `curves_uri` и минимум одно из полей `curves_version_id` и `curves_etag`. Примеры сообщений находятся в [фикстуре задачи](testdata/task_v2.json), [фикстуре успеха](testdata/events/success_v2.json) и [фикстуре ошибки](testdata/events/error_v2.json).

Воркер сохраняет cashflow, PV и запись в `worker_results.completed_attempts` одним коммитом. Затем он публикует `success` и подтверждает задачу после подтверждения публикации от JetStream. Для `error` v2 обязательны `error_code` и `error`. Control Plane проверяет текущую попытку и число строк в маркере, фиксирует указатель в `public.cp_accepted_attempts` и обновляет состояние батча в одной транзакции. При отсутствии маркера событие возвращается в очередь. Просроченная попытка не меняет указатель после выдачи новой попытки.

SQL хранится в `infrastructure/migrations/control-plane`. Для тестов с PostgreSQL и локального Compose по умолчанию нужен соседний каталог `../infrastructure`. Другой абсолютный путь к SQL задаётся через `CP_MIGRATIONS_DIR`. CI получает только этот каталог из `<owner>/infrastructure`. Имя репозитория можно изменить переменной `INFRA_REPOSITORY`, для приватного репозитория требуется секрет `ZIMMES_REPO_READ_TOKEN`.

Перед запуском примените миграции Control Plane до `0005_task_progress.sql`. Перед включением v2 примените миграцию воркера к той же PostgreSQL и выдайте Control Plane доступ на чтение `worker_results.completed_attempts`. Потребители читают представления после `results_ready=true`.

## Уведомления о готовности снимка по gRPC

Источник контракта — [snapshot.proto](api/zimmes/snapshots/v1/snapshot.proto).
Метод `zimmes.snapshots.v1.SnapshotService/NotifyPrepared` возвращает
`run_id` после сохранения уведомления. Повтор с тем же снимком и метаданными
идемпотентен. Невалидный запрос возвращает `InvalidArgument`, конфликт
с сохранёнными данными — `FailedPrecondition`. Обработчики HTTP и gRPC
используют один метод `Service.Prepared`.

По умолчанию сервер слушает `127.0.0.1:9090`. Переменная `GRPC_ADDRESS`
задаёт адрес привязки. Соединение без TLS и аутентификации предназначено
только для доверенной сети. Обновляйте сервер до переключения клиента.

Для генерации положите репозитории control-plane и data-prep рядом.
Установите protoc 29.3 и добавьте каталог Go-бинарников в PATH.

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1
./api/generate.sh
git diff --exit-code -- internal/snapshotv1
git -C ../data-prep diff --exit-code -- internal/snapshotv1
```

Сгенерированные файлы хранятся в обоих репозиториях для независимой
сборки. При изменении схемы обновите оба комплекта. Для новых полей
используйте новые номера, удалённые номера и имена помещайте в `reserved`.
Для несовместимых изменений создайте отдельный пакет v2.
