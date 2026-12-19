# Лабораторная работа № 3. MapReduce и DuckDB

[Отчёт с исходными скриншотами](output/pdf/Lapshin_Maksim_J3311_HW3.pdf)

Вариант Go. В сохранённом опыте использовался Moto Server. Манифест для повторного запуска настроен на RustFS. Для него нужны переменные окружения `AWS_ACCESS_KEY_ID` и `AWS_SECRET_ACCESS_KEY`, доступные и Docker Compose, и скриптам. Локальный адрес S3 — `127.0.0.1:9000`. Не запускайте два сервера на одном порту.

Данные для полного расчёта — каталог `hh` с 10 000 JSON-файлов. Скрипты запускаются из папки `hw3` с Python 3.12. Нужны boto3, duckdb, pandas и psutil.

```powershell
docker compose up -d
python 00_create_bucket.py
python 01_upload_to_s3.py
python 02_mapreduce.py
python 03_duckdb.py
python 04_analytics.py
python 05_profiler.py
```

[MapReduce](mr_results.json) и [DuckDB](duckdb_results.json) содержат исходные частоты. Исправленная версия MapReduce дополнительно пишет `results/S.json`, `results/P.json` и `results/T.json` в бакет `hh-lake`.

В [старой таблице зарплат](salary_impact.csv) и [старой таблице регионов](region_stats.csv) объединены суммы разных валют. Эти файлы соответствуют скриншоту. Новые выгрузки DuckDB с фильтром RUR получают суффикс `_rur`. В отчёте зарплаты сравниваются отдельно по рублёвым предложениям из сохранённого JSONL.

[Медианы пар и троек](salary_stacks.csv) и [региональные частоты](regional_stacks.csv) собраны при подготовке отчёта. Команда для их воспроизведения по сохранённому файлу — `python report_tables.py путь_к_vacancies.jsonl`. Скрипт не обращается к S3. В git исходные вакансии не включены.

В исходном профиле измерялась память родительского процесса. Изменённый код измеряет память дочернего процесса и выводит каждую попытку. Новых замеров нет.
