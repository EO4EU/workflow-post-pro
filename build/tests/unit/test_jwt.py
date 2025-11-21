import os
# import jwt
from pprint import pprint
import requests


if __name__ == "__main__":
    client_id = os.environ["OPENSEARCH_CLIENT_ID"]
    client_secret = os.environ["OPENSEARCH_CLIENT_SECRET"]

    response = requests.post(
        "https://auth.apps.eo4eu.eu/auth/realms/EO4EU/protocol/openid-connect/token",
        data = {
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": "openid profile email groups roles"
        }
    )
    if response.status_code != 200:
        print(f"Bad response: HTTP {response.status_code} - {response.text}")
        exit(1)

    resp_json = response.json()
    pprint(resp_json)
