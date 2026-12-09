
import os
import json
from google.cloud import pubsub_v1

project_id = os.environ["PROJECT_ID"]
subscription_id = os.environ["PUBSUB_SUBSCRIPTION"]

# Povezivanje sa subscriptionom
subscriber = pubsub_v1.SubscriberClient()

subscription_path = subscriber.subscription_path(
    project_id, subscription_id
)

# Funkcija koja obraduje primljene poruke
def callback(message):
    try:
        data = json.loads(message.data.decode("utf-8"))

        print("\nPrimljena objava:")
        print(json.dumps(data, indent=2, ensure_ascii=False))

        message.ack()
    except Exception as error:
        print("Greska pri obradi poruke:", error)
        message.nack()

print("Consumer ceka poruke...")

streaming_pull = subscriber.subscribe(
    subscription_path,
    callback=callback
)

try:
    streaming_pull.result()
except KeyboardInterrupt:
    streaming_pull.cancel()
    print("Consumer zaustavljen.")
