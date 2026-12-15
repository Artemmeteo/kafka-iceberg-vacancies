import argparse
import json
import os
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

from streaming.catalog import open_catalog
from streaming.messaging import now

COUNT = 150
STOP_AFTER = 75
PAUSE_SECONDS = 120
CLI = [
    "docker", "compose", "exec", "-T", "kafka",
    "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "127.0.0.1:9092",
]


def events(path, kind):
    return [
        event
        for line in path.read_text(encoding="utf-8").splitlines(keepends=True)
        if line.startswith("{") and line.endswith("\n")
        if (event := json.loads(line))["event"] == kind
    ]


def watermark(consumer, topic):
    return consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)


def pending_ids(table_name, sent_ids):
    with open_catalog() as catalog:
        column = catalog.load_table(table_name).scan(selected_fields=("vacancy_id",)).to_arrow()
    ids = column["vacancy_id"].to_pylist()
    return len(ids), sorted(sent_ids.difference(ids))


def read_group(group, topic, path, phase):
    command = [*CLI, "--describe", "--group", group, "--offsets"]
    sampled_at = now()
    command_result = subprocess.run(command, capture_output=True, text=True, timeout=20)
    output = command_result.stdout + command_result.stderr
    with path.open("a", encoding="utf-8") as log:
        log.write(f"[{sampled_at}] {phase}\n{output}\n")
    command_result.check_returncode()
    for line in command_result.stdout.splitlines():
        fields = line.split()
        if fields[:3] == [group, topic, "0"]:
            current, end, lag = map(int, fields[3:6])
            return {"sampled_at": sampled_at, "current_offset": current, "log_end_offset": end, "lag": lag}
    raise RuntimeError(f"В выводе Kafka отсутствуют offsets {group} / {topic}")


def wait_offset(process, path, target):
    deadline = time.monotonic() + 600
    while time.monotonic() < deadline:
        commits = events(path, "committed")
        if commits and commits[-1]["next_offset"] >= target:
            return commits[-1]
        if process.poll() is not None:
            raise RuntimeError(f"Процесс завершился до offset {target}: {path}")
        time.sleep(0.035)
    raise TimeoutError(f"Не дождались offset {target}: {path}")


def stop_process(process):
    if process.poll() is None:
        process.send_signal(signal.SIGINT)
        try:
            process.wait(timeout=8)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def active_duration(received, committed):
    return (
        datetime.fromisoformat(committed[-1]["time"]) - datetime.fromisoformat(received[0]["time"])
    ).total_seconds()


def main():
    parser = argparse.ArgumentParser(description="Зачётный прогон и проверка рестарта")
    parser.add_argument("--run-dir", type=Path, default=Path("logs/graded"),
                        help="Новая папка для журналов и сводки (по умолчанию logs/graded)")
    run_dir = parser.parse_args().run_dir
    if run_dir.exists():
        parser.error(f"Папка {run_dir} уже существует. Укажите новую через --run-dir")

    vacancies_topic = os.environ["KAFKA_VACANCIES_TOPIC"]
    answers_topic = os.environ["KAFKA_ANSWERS_TOPIC"]
    decision_group = os.environ["KAFKA_DECISION_GROUP"]
    sink_group = os.environ["KAFKA_SINK_GROUP"]
    table_name = os.environ["ICEBERG_ANSWERS_TABLE"]
    manifest = json.loads(Path("data/vacancy_ids.json").read_bytes())
    ids = manifest["vacancy_ids"]
    sent_ids = set(ids)
    if len(ids) != COUNT or len(sent_ids) != COUNT:
        raise ValueError(f"Ожидался батч из {COUNT} уникальных вакансий")

    probe = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": f"{decision_group}-inspection",
        "enable.auto.commit": False,
    })
    with ExitStack() as stack:
        stack.callback(probe.close)
        for topic in (vacancies_topic, answers_topic):
            if watermark(probe, topic) != (0, 0):
                raise RuntimeError(f"Топик {topic} должен быть пуст перед первым зачётным прогоном")
        if pending_ids(table_name, sent_ids)[0]:
            raise RuntimeError(f"Таблица {table_name} должна быть пустой перед первым зачётным прогоном")

        run_dir.mkdir(parents=True)
        print(f"Зачётный прогон: {run_dir}", flush=True)

        def start(service, filename, *args):
            with (run_dir / filename).open("w", encoding="utf-8") as logfile:
                process = subprocess.Popen(
                    [sys.executable, "-m", f"streaming.{service}", *args],
                    stdout=logfile, stderr=subprocess.STDOUT,
                )
            stack.callback(stop_process, process)
            return process

        def sample(phase):
            measured = read_group(decision_group, vacancies_topic, run_dir / "kafka_lag.log", phase)
            iceberg_sampled_at = now()
            rows, missing = pending_ids(table_name, sent_ids)
            recorded = dict(measured, phase=phase, iceberg_sampled_at=iceberg_sampled_at,
                            iceberg_rows=rows, pending_iceberg=len(missing))
            with (run_dir / "metrics.jsonl").open("a", encoding="utf-8") as log:
                log.write(json.dumps(recorded) + "\n")
            return recorded

        sink = start("sink", "sink.log")
        producer = start("producer", "producer.log")
        if producer.wait(timeout=120):
            raise RuntimeError("Producer завершился с ошибкой")
        published = events(run_dir / "producer.log", "published")
        if [event["vacancy_id"] for event in published] != ids or watermark(probe, vacancies_topic) != (0, COUNT):
            raise RuntimeError("Публикации Kafka расходятся с манифестом батча")

        first_log = run_dir / "decision_before.log"
        first = start("decision", first_log.name)
        wait_offset(first, first_log, 30)
        with ThreadPoolExecutor(max_workers=1) as sampler:
            processing_sample = sampler.submit(sample, "processing")
            wait_offset(first, first_log, STOP_AFTER)
            first.kill()
            stopped_monotonic = time.monotonic()
            stopped_at = now()
            killed_status = first.wait(timeout=10)
            processing = processing_sample.result()
        if killed_status != -signal.SIGKILL:
            raise RuntimeError(f"Ожидали SIGKILL, exit status={killed_status}")

        stopped = sample("stopped")
        position = stopped["current_offset"]
        if not 70 <= position <= 80:
            raise RuntimeError(f"После остановки ожидали offset 70–80, получено {position}")
        print(f"Decision Service остановлен SIGKILL при offset {position}, лаг {stopped['lag']}", flush=True)

        time.sleep(max(0, stopped_monotonic + PAUSE_SECONDS / 2 - time.monotonic()))
        paused = sample("mid_pause")
        time.sleep(max(0, stopped_monotonic + PAUSE_SECONDS - time.monotonic()))
        before_restart = sample("before_restart")
        if paused["current_offset"] != position or before_restart["current_offset"] != position:
            raise RuntimeError("Offset группы изменился во время остановки Decision Service")

        resume_log = run_dir / "decision_after.log"
        resumed_at = now()
        pause_duration = time.monotonic() - stopped_monotonic
        resumed = start("decision", resume_log.name, "--limit", str(COUNT - position))
        print(f"Decision Service перезапущен через {pause_duration:.1f} с с группой {decision_group}", flush=True)
        wait_offset(resumed, resume_log, COUNT)
        if resumed.wait(timeout=12):
            raise RuntimeError("Decision Service завершился с ошибкой после возобновления")

        received_before = events(first_log, "received")
        received_after = events(resume_log, "received")
        first_after = received_after[0]
        if first_after["offset"] != position or first_after["vacancy_id"] != ids[position]:
            raise RuntimeError("Первое сообщение после рестарта расходится с сохранённой позицией")

        _, answers_end = watermark(probe, answers_topic)
        wait_offset(sink, run_dir / "sink.log", answers_end)
        complete = sample("complete")
        sink_state = read_group(sink_group, answers_topic, run_dir / "kafka_lag.log", "sink_complete")
        if complete["lag"] or sink_state["lag"] or complete["pending_iceberg"] or complete["iceberg_rows"] != COUNT:
            raise RuntimeError("На завершении есть лаг или состав Iceberg отличается от батча")

        commits_before = events(first_log, "committed")
        commits_after = events(resume_log, "committed")
        commits = commits_before + commits_after
        if [event["vacancy_id"] for event in commits] != ids:
            raise RuntimeError("Журнал подтверждений Decision Service расходится с манифестом")
        active_seconds = active_duration(received_before, commits_before) + active_duration(received_after, commits_after)
        summary = {
            "batch_sha256": manifest["batch_sha256"],
            "source_snapshot_id": manifest["snapshot_id"],
            "decision_group": decision_group,
            "sink_group": sink_group,
            "model": os.environ["OLLAMA_MODEL"],
            "table": table_name,
            "published": len(published),
            "answers_messages": answers_end,
            "completed": len(commits),
            "kill_signal": killed_status,
            "stopped_at": stopped_at,
            "restarted_at": resumed_at,
            "pause_seconds": pause_duration,
            "first_received_after_restart": first_after,
            "active_seconds": active_seconds,
            "vacancies_per_active_minute": COUNT * 60 / active_seconds,
            "samples": [processing, stopped, paused, before_restart, complete],
            "sink_final": sink_state,
        }
        (run_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        print(f"Прогон завершён: {COUNT} строк, лаг 0, {summary['vacancies_per_active_minute']:.1f} вакансий/мин", flush=True)


if __name__ == "__main__":
    main()
