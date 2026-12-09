import json
import random
from datetime import datetime, timedelta

# cat de des apare fiecare problema, relativ la celelalte
PROBLEMS = {
    "duplicate": 2,
    "missing_field": 1,
    "broken_json": 0.5,
    "event_type_case": 1,
    "bad_price": 1,
    "late": 2,
}


def to_messages(event, dirty_rate):
    # intoarce mesajele de trimis in kafka pentru un eveniment: de obicei unul curat,
    # dar cu probabilitatea dirty_rate evenimentul e stricat intr-un fel
    if random.random() >= dirty_rate:
        return [json.dumps(event)]

    problem = random.choices(list(PROBLEMS), weights=list(PROBLEMS.values()))[0]
    event = dict(event)

    # eveniment duplicat
    if problem == "duplicate":
        return [json.dumps(event), json.dumps(event)]
    # text taiat in doua
    if problem == "broken_json":
        text = json.dumps(event)
        return [text[: len(text) // 2]]
    # stergem unul din fielduri
    if problem == "missing_field":
        del event[random.choice(["user_session", "product_id"])]
    # event type inconsistent: "VIEW", "View", "  view  "
    elif problem == "event_type_case":
        e = event["event_type"]
        event["event_type"] = random.choice([e.upper(), e.title(), f" {e} "])
    # pret negativ, 0, sau ca text
    elif problem == "bad_price":
        event["price"] = random.choice([-event["price"], 0, str(event["price"])])
    # timpul cu cateva minute inainte fata de cand apare in kafka
    elif problem == "late":
        t = datetime.fromisoformat(event["event_time"]) - timedelta(minutes=random.randint(1, 10))
        event["event_time"] = t.isoformat(timespec="milliseconds")

    return [json.dumps(event)]
