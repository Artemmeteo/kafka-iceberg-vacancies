# Потоковая обработка вакансий

Проект обрабатывает вакансии, модель Kev определяет грейд и формат работы каждой вакансии. Результаты сохраняются в Iceberg и выгружаются в CSV.

[Отчёт](report/streaming-kafka-report.pdf)

## Структура проекта

```text
hw_streaming_kafka/
├── compose.yaml
├── pyproject.toml
├── uv.lock
├── .python-version
├── .env.example
├── .gitignore
├── README.md
├── streaming/
│   ├── __init__.py
│   ├── catalog.py              # подключение к каталогу Iceberg из ДЗ № 6
│   ├── prepare_batch.py        # сортировка и дедупликация вакансий из Silver
│   ├── setup.py                # создание топиков и таблицы ответов
│   ├── messaging.py            # публикация, чтение и проверка сообщений Kafka
│   ├── producer.py             # отправка вакансий в vacancies
│   ├── decision.py             # вопросы к Kev и публикация в answers
│   └── sink.py                 # запись ответов из Kafka в Iceberg
├── schemas/
│   ├── vacancies.json
│   └── answers.json
├── scripts/
│   ├── benchmark_work_format.py # сравнение целых описаний и чанков
│   ├── classify_example.py      # отдельный запрос к модели для одной вакансии
│   ├── graded_run.py            # замеры и тест остановки Decision Service
│   └── verify_results.py        # сверка Kafka, Iceberg и CSV
├── data/
│   ├── vacancy_ids.json         # ID снапшота, хеш и упорядоченные ID батча
│   ├── work_format_labels.json  # ручная разметка для эксперимента
│   └── vacancies.jsonl          # локальный батч, создаётся при подготовке
├── logs/
├── report/
│   └── streaming-kafka-report.pdf
└── results/
    └── answers.csv
```

## Этапы 

1. **Выборка.** Из `silver.java_vacancies` взял 150 вакансий. Сортировка по дате публикации и числовому `vacancy_id` по убыванию. Для каждого точного описания оставиляем первую строку.
2. **Kafka.** Один брокер в Docker и два топика по одной партиции. В `vacancies` передаются вакансии, в `answers` — ответы. Форматы описаны в `schemas/`.
3. **Сервисы.** Producer отправляет батч по одной вакансии. Decision Service задаёт Ollama два вопроса с вариантами ответа. Sink читает `answers` и записывает строки в `streaming.answers`. Offset подтверждается после успешной публикации ответа или записи в Iceberg. При повторной доставке Sink сохраняет первую строку на `vacancy_id`.
4. **Зачётный прогон.** Обработал 150 вакансий и остановил Decision Service через `SIGKILL` после 75 подтверждений. Через 122,1 с сервис стартовал с прежней группой и первым прочитал offset `75`.
5. **Сверка и экспорт.** Сравнил отправленные ID с таблицей, проверил JSON-схемы и совпадение всех полей ответов Kafka и Iceberg. В таблице 150 строк, пропусков, лишних ID и дублей нет. [Вывод проверки](logs/graded/verification.log) · [Выгрузка из Iceberg](results/answers.csv)

## Модель, эксперимент и метрики

Использовал **Kev 0.8B Q8_0** (`kev-gguf:0.8b-q8_0`) через Ollama. В запросе `/v1/systemone` каждый вопрос имеет тип `choice` и набор меток в `criteria`. Из ответа Ollama сервис берёт `answers.grade.choice` и `answers.work_format.choice`

На 20 самых длинных описаниях сравнил определение формата работы по полному тексту и по чанкам до 1 600 символов с перекрытием 240. Для чанков приоритет ответов был таким: удалённо, гибрид, офис, не указано.

| Режим | Совпадения с разметкой | Запросы | Время без прогрева |
|---|---:|---:|---:|
| Целое описание | 9 из 20 | 20 | 15,17 с |
| Чанки | 9 из 20 | 54 | 20,76 с |

Формат изменился у 8 вакансий. В обоих режимах модель пропустила все 11 вакансий с удалённым или гибридным форматом. Все 20 полных текстов поместились в контекст 4 096 токенов. Для зачётного прогона выбрал целый текст, поскольку чанки дали столько же совпадений (только на этой тестовой выборке) и заняли в 1,37 раза больше времени.
Результаты естественны, просто нужно попробовать взять вакансии так, чтобы их описание не вмещалось в контекст, тогда эксперимент будет более показательным, на выбранных вакансиях полное описание вмещалось в контекст, поэтому от разбиения на батчи смысла немного.
[Разметка](data/work_format_labels.json) · [Результаты эксперимента](logs/work_format_benchmark.json)

После зачётного прогона повторил сравнение на всех 150 вакансиях.

| Режим на 150 вакансиях | Запросы | Время без прогрева |
|---|---:|---:|
| Целое описание | 150 | 72,80 с | 
| Чанки | 265 | 91,39 с | 

На фрагменты разбилось 101 описание. Ответ изменился у 29 из 150 вакансий, а чанки заняли в 1,26 раза больше времени. Модель присвоила метку «офис» 84 вакансиям по целому тексту и 108 по чанкам. Все целые описания поместились в контекст. Самый длинный запрос занял 1 268 из 4 096 токенов.  [Замеры на всём батче](logs/work_format_benchmark_full.json)

Скорость составила **95,9 вакансии в минуту** за 93,86 с активной обработки. Лаг группы модели при замерах составил **118 → 75 → 0**. Столько же вакансий на этих замерах ожидало записи в Iceberg. Финальный лаг обеих групп равен нулю. [Сводка прогона](logs/graded/summary.json) 

## Воспроизведение результатов

### Kafka, RustFS и Ollama

```bash
uv sync --locked
docker compose -f ../hw_iceberg_pyspark/compose.yaml --env-file ../hw_iceberg_pyspark/.env up -d rustfs
docker compose -p hw_streaming_kafka up -d --wait kafka
```

```bash
OLLAMA_NUM_PARALLEL=1 OLLAMA_CONTEXT_LENGTH=4096 ollama serve
```

Если в `ollama list` ещё нет `kev-gguf:0.8b-q8_0`, нужно импортировать сборку GGML.



### Сверка сохранённого прогона

Команда проверяет готовый CSV по сохранённому снапшоту ответов и сообщениям исходного прогона в Kafka.

```bash
uv run --locked --env-file ../hw_iceberg_pyspark/.env --env-file .env \
  python -m scripts.verify_results logs/graded --snapshot-id 4174905872348789018 --check-only
```

### Для повторного запуска на 150 вакансиях

Для повторения используйте отдельную копию проекта рядом с ДЗ № 6. Бенчмарк и выгрузка запишут результаты в файлы этой копии. Используйте тот же брокер Kafka, а топики, группы и таблицу задайте отдельно.

```bash
uv sync --locked

hw_run() {
  uv run --locked --env-file ../hw_iceberg_pyspark/.env --env-file .env \
    --env-file .env.recheck "$@"
}

hw_run python -m streaming.prepare_batch --snapshot-id 574945962869203921
hw_run python -m scripts.benchmark_work_format
hw_run python -m streaming.setup
hw_run python -m scripts.graded_run --run-dir logs/graded_recheck
hw_run python -m scripts.verify_results logs/graded_recheck
hw_run python -m scripts.benchmark_work_format --all
```

Для исходной выборки нужен сохранённый снапшот Silver `574945962869203921`. После пересборки можно опустить `--snapshot-id` и выполнить новый прогон с текущим Silver.

## Запуск модели отдельно

Запуск модели на вакансии представлен здесь [scripts/classify_example.py](scripts/classify_example.py)

```bash
uv run --locked --env-file .env python -m scripts.classify_example
```
