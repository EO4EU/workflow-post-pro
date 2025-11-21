import os
import logging
from pprint import pprint
from elasticsearch import Elasticsearch
from post_pro.elasticsearch import ELSDriver


logger = logging.getLogger("test")
logging.basicConfig()
logger.setLevel(logging.DEBUG)


if __name__ == "__main__":
    els_client = Elasticsearch(
        hosts = ["http://localhost:9200"],
        timeout = 1000,
        retry_on_timeout = True,
        max_retries = 5,
        http_auth = (
            os.environ["ELASTIC_USERNAME"],
            os.environ["ELASTIC_PASSWORD"],
        )
    )

    els_driver = ELSDriver(
        els_client = els_client,
        logger = logger
    )

    # els_driver.connect()
    # pprint(els_driver.source(""))
    # for path in ["4eo4eucsv", "xnpycsv"]:
    #     pprint(els_driver.columns(path))

    index = "resultuc5cfactort34sbfresampledb02b03b04tiffcfactorresultjson"
    query = {
        "size": 1,
        "query": {"match_all": {}}
    }
    resp = els_client.search(index = index, body = query)
    print(resp)

