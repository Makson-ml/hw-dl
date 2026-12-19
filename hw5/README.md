# Лабораторная работа № 5. Управление ресурсами в Kubernetes

Лапшин Максим Константинович, J3311 · Вариант Go (Golang) · 19.12.2026

[Отчёт PDF](output/pdf/Lapshin_Maksim_J3311_HW5.pdf) · [Манифесты](k8s/) · [Журналы](logs/) · [Скриншоты](screens/) · [Топ-10](results/top10.json)

## Что получилось

Для расчёта используется функция `mapper` из [ДЗ № 3](../hw3/02_mapreduce.py). Отбираются ключи типа `P`. Для обоих запусков проверены все **1 790** пар, **3 665** вхождений и порядок топ-10 из [эталона](../hw3/mr_results.json). При равных частотах сохраняется порядок первого появления пар.

| Место | Навыки | ДЗ № 3 | Один Pod | Четыре части + reduce |
|---:|---|---:|---:|---:|
| 1 | golang, postgresql | 45 | 45 | 45 |
| 2 | go, golang | 33 | 33 | 33 |
| 3 | golang, sql | 29 | 29 | 29 |
| 4 | docker, postgresql | 29 | 29 | 29 |
| 5 | golang, kubernetes | 29 | 29 | 29 |
| 6 | docker, golang | 28 | 28 | 28 |
| 7 | go, postgresql | 25 | 25 | 25 |
| 8 | git, golang | 24 | 24 | 24 |
| 9 | postgresql, sql | 23 | 23 | 23 |
| 10 | golang, linux | 22 | 22 | 22 |

| Опыт | Результат | Подтверждение |
|---|---|---|
| Память | При 32 MiB контейнер завершился с OOMKilled, код 137 | [describe](logs/03-oom.log) |
| Выбор предела | Пик cgroup 47,238 MiB × 1,25 с округлением вверх до кратного 8 MiB даёт 64 MiB. Повторный запуск успешен | [Профиль и проверка](logs/04-memory.log) |
| S3 | Внешний MinIO и MinIO внутри Kubernetes содержат одинаковый JSONL. Проверено по SHA-256 | [Внешнее хранилище](logs/02-cluster.log), [перенос](logs/05-parallel.log) |
| Indexed Job | 2 469 + 2 468 + 2 545 + 2 518 = 10 000 строк. Фаза map заняла 9 с, reduce 5 с, одиночный Job 6 с | [Время](logs/10-jobs.log), [сверка](logs/06-verify.log) |
| Ожидание | Две заявки по 12 CPU превышают доступные 20 CPU. После освобождения места cpu-wait запущен | [Планирование](logs/07-scheduling.log) |
| Вытеснение | urgent с приоритетом 100 вытеснил cpu-wait с приоритетом −100. UID совпадает с событием Preempted | [События](logs/09-events.log) |
| Квота | 100m MinIO + 300m allowed + 300m excess > 500m. При создании excess получен Forbidden | [ResourceQuota](logs/08-quota.log) |

## Проверка без кластера

Из папки `hw5` выполните `python verify.py`. Нужен только Python 3.12. Скрипт проверяет [одиночный](results/single.json) и [параллельный](results/parallel.json) результаты и заново формирует `results/top10.json`. Для теста границ `python test_ranges.py` нужен boto3.

## Воспроизведение в новом локальном кластере

Использовались Windows, PowerShell 7, Docker Desktop с контейнерами Linux (WSL 2), kind v0.30.0, kubectl, Python 3.12 и cgroup v2 с файлом `memory.peak`. Порты 19000 и 19001 на localhost должны быть свободны. Команды выполняются из корня репозитория. Утилита kind должна быть в PATH.

Нужна исходная папка `hh` с 10 000 JSON-файлов из ДЗ № 3. Сырые вакансии и доступы не входят в Git. Перед повторным запуском сохраните исходные журналы или используйте другую рабочую копию. Сценарий записывает результаты и меняет лимиты в трёх манифестах по новому замеру.

```powershell
$env:PYTHONUTF8 = '1'
python -m pip install boto3==1.43.123
Set-Location hw5
python prepare.py .\hh | Tee-Object logs/00-input.log
python test_ranges.py
Set-Location ..
docker build --progress=plain -t hw5-pairs:1 -f hw5/Dockerfile . 2>&1 | Tee-Object hw5/logs/01-build.log
docker pull bitnamilegacy/minio:latest
$env:KUBECONFIG = Join-Path $PWD 'hw5/lab.kubeconfig'
kind create cluster --name hw5-go --image kindest/node:v1.34.0 --kubeconfig $env:KUBECONFIG --wait 120s 2>&1 | Tee-Object hw5/logs/01-kind.log
New-Item -ItemType Directory -Force hw5/.work
docker image save --platform linux/amd64 -o hw5/.work/images.tar hw5-pairs:1 bitnamilegacy/minio:latest
kind load image-archive hw5/.work/images.tar --name hw5-go
python hw5/lab.py
kubectl -n hw5 get jobs,pods,svc,pvc,quota
```

Если набор лежит в другом месте, замените ` .\hh` в команде подготовки на его путь. В этом запуске файл имел размер 55 004 037 байт. Контрольная сумма приведена в [журнале подготовки](logs/00-input.log). MinIO из предыдущего Compose развёрнут заново на архивной сборке Bitnami [указанной версии](logs/02-minio.log). Ключи создаются случайно. Данные в Kubernetes записываются на PVC размером 1 GiB.

Сценарий запускается один раз в чистом кластере `kind-hw5-go`. Можно выполнять шаги по очереди командой `python hw5/lab.py <шаг>` в порядке `setup`, `memory`, `parallel`, `schedule`, `quota`. Для узла с другим числом CPU подберите в `cpu-holder.yaml`, `cpu-wait.yaml` и `urgent.yaml` одинаковый запрос и лимит, чтобы одна задача помещалась, а две вместе не помещались. Квота применяется последней, иначе она ограничит запуск предыдущих экспериментов.

Для остановки внешнего хранилища после переноса выполните `docker stop hw5-source`. Удаление лабораторного кластера командой `kind delete cluster --name hw5-go` уничтожит его PVC. Контейнер-источник удаляется отдельно командой `docker rm hw5-source` после остановки.
