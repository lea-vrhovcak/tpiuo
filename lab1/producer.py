
import os
import json
import requests
from google.cloud import pubsub_v1

# Podaci o Google Cloud projektu
project_id = os.environ["PROJECT_ID"]
topic_id = os.environ["PUBSUB_TOPIC"]

# Povezivanje s Pub/Sub topicom
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_id)

# Hacker News API
url = "https://hn.algolia.com/api/v1/search"

params = {
    "query": "data engineering",
    "tags": "story",
    "hitsPerPage": 10
}

# Dohvacanje podataka HTTP zahtjevom
response = requests.get(url, params=params, timeout=20)
response.raise_for_status()

posts = response.json()["hits"]

# Slanje svih 10 objava u Pub/Sub
for post in posts:
    message = json.dumps(post, ensure_ascii=False)
    data = message.encode("utf-8")

    future = publisher.publish(topic_path, data)
    message_id = future.result()

    print("Poslana objava:", post.get("title"))
    print("Message ID:", message_id)

print("Ukupno poslanih objava:", len(posts))
