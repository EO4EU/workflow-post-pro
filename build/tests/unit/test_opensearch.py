import os
import json
import logging
import certifi
import requests
from pprint import pprint
from post_pro.elasticsearch import ELSDriver
from opensearchpy import OpenSearch


logger = logging.getLogger("test")
logging.basicConfig()
logger.setLevel(logging.DEBUG)


def _get_jwt(client_id, client_secret) -> str:
    response = requests.post(
        "https://auth.apps.eo4eu.eu/auth/realms/EO4EU/protocol/openid-connect/token",
        data = {
            "grant_type":    "client_credentials",
            "scope":         "openid profile email groups roles",
            "client_id":     client_id,
            "client_secret": client_secret,
        }
    )
    if response.status_code != 200:
        raise ConnectionError(
            f"Failed to get JWT: HTTP {response.status_code} - {response.text}"
        )

    return response.json()["access_token"]


def _test_bulk(client):
    test_index = "workflow-test-bulk0"
    start = 4
    bulk_req = [
        {"index": {"_index": test_index, "_id": 0}},
        {"test": True, "id": start},
        {"index": {"_index": test_index, "_id": 1}},
        {"test": True, "id": start + 1},
    ]
    client.bulk("\n".join([json.dumps(action) for action in bulk_req]))


def _print_mapping(client):
    indices = [
        "workflow-base-insitubandscsv"
    ]

    for index in indices:
        print(index)
        print(els_client.indices.get_mapping(index = index))

def _test_array(client):
    test_index = "workflow-test-array0"
    try:
        client.indices.delete(test_index)
    except Exception as e:
        print(f"Failed to delete \"{test_index}\": {e}")

    client.indices.create(
        test_index,
        body = {
            "mappings": {
                "properties": {
                    "col0": {"type": "integer"},
                    "col1": {"type": "double"},
                    "col2": {"type": "text"},
                    # "col3": {"type": "integer"},
                }
            }
        }
    )

    client.index(
        test_index,
        body = {
            "col0": 8,
            "col1": 4.566,
            "col2": "some",
        },
        id = "1",
        refresh = True
    )
    client.index(
        test_index,
        body = {
            "col0": 9,
            "col1": 6.566,
            "col2": "words",
        },
        id = "2",
        refresh = True
    )
    client.index(
        test_index,
        body = {
            "col0": [10, 11],
            "col1": [3.212, 6.566],
            "col2": ["and", "more"],
        },
        id = ["3", "4"],
        refresh = True
    )
    print(client.get(id = "3", index = test_index))


def _clear_all(client):
    client.indices.delete("workflow-base-*")
    client.indices.delete("workflow-test-*")


if __name__ == "__main__":
    jwt = _get_jwt(
        os.environ["OPENSEARCH_CLIENT_ID"],
        os.environ["OPENSEARCH_CLIENT_SECRET"],
    )
    db_config = {
        "hosts": ["https://index-api-ecmwf-eo4eu-test.internal.eo4eu.eu"],
        "timeout": 1000,
        "retry_on_timeout": True,
        "max_retries": 5,
        "use_ssl": True,
        "ca_certs": certifi.where(),
        "headers": {
            "Authorization": f"Bearer {jwt}",
        },
    }
    client = OpenSearch(**db_config)

    _test_array(client)

    # els_driver.connect()

    # els_driver.connect()
    # pprint(els_driver.source(""))
    # for path in ["4eo4eucsv", "xnpycsv"]:
    #     pprint(els_driver.columns(path))

    # index = "resultuc5cfactort34sbfresampledb02b03b04tiffcfactorresultjson"
    # query = {
    #     "size": 1,
    #     "query": {"match_all": {}}
    # }
    # resp = els_client.search(index = index, body = query)
    # print(resp)


