import json
import os

import httpx

from streaming.decision import classify
from streaming.messaging import validator


def main():
    vacancy = {
        "vacancy_id": 1,
        "name": "Senior Java Developer",
        "description": "Ищем старшего Java-разработчика. Формат работы полностью удалённый.",
    }

    with httpx.Client(base_url=os.environ["OLLAMA_BASE_URL"], timeout=120, trust_env=False) as client:
        answer = classify(client, os.environ["OLLAMA_MODEL"], vacancy)

    validator("answers").validate(answer)
    print(json.dumps(answer, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
