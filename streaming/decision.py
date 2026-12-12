import os

import httpx

from .messaging import consume, new_producer, now, parse_limit, publish


QUESTIONS = {
    "grade": {
        "type": "choice",
        "instructions": "Какой грейд лучше всего соответствует позиции и обязанностям?",
        "criteria": {"junior": "Начинающий разработчик", "middle": "Самостоятельный разработчик",
                     "senior": "Старший разработчик", "lead": "Руководитель команды разработки"},
    },
    "work_format": {
        "type": "choice",
        "instructions": (
            "Какой формат предлагается сотруднику этой вакансии на момент найма? "
            "Если доступны разные форматы, выбери полностью удалённый, затем гибридный. "
            "Удалёнка других сотрудников и возможная удалёнка в будущем не считаются. "
            "Офисное рабочее место в условиях вакансии указывает на офис. "
            "Гибкий график сам по себе не определяет формат."
        ),
        "criteria": {"офис": "Работа в офисе", "гибрид": "Часть времени в офисе, часть из дома",
                     "удалённо": "Полностью удалённая работа",
                     "не указано": "Формат работы в вакансии не указан"},
    },
}


def ask_ollama(client, model, name, description, questions):
    response = client.post("/v1/systemone", json={
        "model": model,
        "state": name + "\n\n" + description,
        "questions": questions,
    })
    response.raise_for_status()
    return response.json()


def classify(client, model, vacancy):
    answers = ask_ollama(client, model, vacancy["name"], vacancy["description"], QUESTIONS)["answers"]
    return {
        "vacancy_id": vacancy["vacancy_id"],
        "grade": answers["grade"]["choice"],
        "work_format": answers["work_format"]["choice"],
        "model": model,
        "answered_at": now(),
    }


def main():
    limit = parse_limit("Классифицировать вакансии через Ollama")
    producer = new_producer()
    model = os.environ["OLLAMA_MODEL"]
    answers_topic = os.environ["KAFKA_ANSWERS_TOPIC"]
    with httpx.Client(base_url=os.environ["OLLAMA_BASE_URL"], timeout=120, trust_env=False) as client:
        def handle(vacancy):
            publish(producer, answers_topic, "answers", classify(client, model, vacancy))

        consume(os.environ["KAFKA_VACANCIES_TOPIC"], os.environ["KAFKA_DECISION_GROUP"],
                "vacancies", handle, limit)


if __name__ == "__main__":
    main()
