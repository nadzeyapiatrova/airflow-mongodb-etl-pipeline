# ETL-пайплайн Airflow + MongoDB (Отзывы TikTok)

Учебный проект по загрузке, очистке и анализу отзывов пользователей TikTok (307 057 записей) с помощью **Apache Airflow**, **Docker** и **MongoDB**.

## Как всё устроено

Проект состоит из двух DAG-ов в Airflow, которые работают в связке через `Dataset` (общие пути к файлам и объект датасета вынесены в единый модуль `dags/config.py`):

1. **`process_data_tiktok` (`dags/tiktok_processing_dag.py` — обработка и очистка данных)**
   - Ждёт появления CSV-файла в папке `data/` (`FileSensor` в режиме `reschedule`, чтобы не блокировать слот воркера на время ожидания).
   - Проверяет, содержит ли файл строки данных (`@task.branch` с проверкой через `pd.read_csv(..., nrows=1)`). Если файл пустой или содержит только заголовки — логирует сообщение и останавливает ветку обработки.
   - Очищает данные внутри группы задач (`TaskGroup`):
     - заменяет пустые значения на `"-"`;
     - приводит даты к формату `datetime` и сортирует отзывы по времени;
     - убирает цифры и лишние спецсимволы из текста комментариев с помощью векторизованного `.str.replace(...)` (сохраняя латиницу, кириллицу, пробелы и базовую пунктуацию), а пустые строки после очистки заменяет обратно на `"-"`;
     - удаляет промежуточные временные файлы (`step1_no_nulls.csv`, `step2_sorted.csv`) после сохранения итогового CSV.
   - После сохранения чистого файла обновляет `Dataset`, чтобы автоматически запустить второй DAG.

2. **`load_tiktok_to_mongodb` (`dags/tiktok_to_mongodb_dag.py` — загрузка в базу данных)**
   - Запускается автоматически, как только первый DAG обновил `Dataset`.
   - Подключается к MongoDB через `MongoHook` и загружает записи в коллекцию `tiktok_db.tiktok_reviews` батчами по 50 000 штук с помощью идемпотентного `upsert` по полю `reviewId` (`bulk_write` с `UpdateOne`).

## Что использовалось
- **Apache Airflow** (DAGs, Sensors, Branching, TaskGroups, Datasets)
- **MongoDB** и **MongoDB Compass**
- **Python** (Pandas, PyMongo)
- **Docker** и **Docker Compose**

## Структура папок
```text
├── dags/
│   ├── config.py                   # Общие пути к файлам и объект Dataset
│   ├── tiktok_processing_dag.py    # Очистка и подготовка данных
│   └── tiktok_to_mongodb_dag.py    # Загрузка данных в MongoDB
├── data/                           # Папка для CSV-файлов (скрыта в .gitignore)
├── screenshots/                    # Скриншоты работы Airflow и запросов в MongoDB
├── docker-compose.yaml             # Настройки контейнеров
├── .gitignore
└── README.md
```

## Как запустить

1. Запустить контейнеры:
   ```bash
   docker compose up -d
   ```
2. Открыть Airflow (`http://localhost:8080`), зайти в **Admin → Connections**:
   - Настроить подключение `mongo_default`: `Connection Type`: `MongoDB`, `Host`: `mongodb`, `Port`: `27017`, логин и пароль из `docker-compose.yaml`, `Extra`: `{"authSource": "admin"}`.
   - Проверить наличие стандартного подключения `fs_default` (`Connection Type`: `File (path)`). Полный путь к исходному файлу задан явно через константу `RAW_FILE_PATH` в `dags/config.py`, поэтому дополнительная настройка `path` внутри `fs_default` не требуется.
3. Положить исходный CSV-файл в папку `data/` и включить оба DAG-а в интерфейсе Airflow.

## Запросы в MongoDB Compass

После загрузки данных выполнены 3 проверочных запроса к коллекции `tiktok_reviews`:

1. **Топ-5 самых частых комментариев** (`"Good"`, `"Nice"`, `"Nice app"`, `"Good app"`, `"Great"`).
2. **Все отзывы, где текст короче 5 символов**.
3. **Средняя оценка (`score`) за каждый день** (с датой в формате `ISODate` / `timestamp`).

## Скриншоты

### Работа DAG-ов в Airflow
![Airflow DAGs](screenshots/airflow_dags.png)

### Результаты запросов в MongoDB Compass

**1. Топ-5 самых популярных комментариев**
![Top 5 Comments](screenshots/query1_top_comments.png)

**2. Комментарии короче 5 символов**
![Short Comments](screenshots/query2_short_comments.png)

**3. Средний рейтинг за каждый день**
![Daily Average Rating](screenshots/query3_daily_rating.png)