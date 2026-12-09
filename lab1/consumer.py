
from flask import Flask, request
import base64
import json

app = Flask(__name__)

@app.route("/listening", methods=["GET"])
def listening_check():
    return "Consumer service is listening", 200

@app.route("/pubsub", methods=["POST"])
def receive_message():
    envelope = request.get_json(silent=True)

    if not envelope or "message" not in envelope:
        return "Neispravna Pub/Sub poruka", 400

    try:
        encoded_data = envelope["message"]["data"]

        decoded_data = base64.b64decode(
            encoded_data
        ).decode("utf-8")

        post = json.loads(decoded_data)

        print(
            "Primljena objava:",
            json.dumps(post, ensure_ascii=False),
            flush=True
        )

        return "", 204

    except Exception as error:
        print("Greska:", error, flush=True)
        return "Greska pri obradi poruke", 400
