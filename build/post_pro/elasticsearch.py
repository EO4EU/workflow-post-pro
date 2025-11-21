import time
import requests
from pathlib import Path
from collections import deque
from datetime import datetime
from multiprocessing import Lock
from opensearchpy import OpenSearch
from eo4eu_comm_utils.comms import Dispatcher
from opensearchpy.helpers import parallel_bulk
from eo4eu_data_utils.stream import Uploader, PathSpec

from .formatter import DataStreamer
from .dispatcher import ping_prometheus


def _flatten_path(path: Path) -> str:
    return "-".join(path.parts)


def _path_to_els_index(path: Path) -> str:
    return "".join(
        c.lower() for c in _flatten_path(path) if c.isalnum()
    )


class ELSDriver(Uploader):
    DEFAULT_AGGREGATIONS = [
        "min",
        "max",
        "value_count",
    ]
    TYPES_TO_AGGREGATE = [
        "double",
        "date",
    ]
    AGG_CONVERTERS = {
        "min": {
            "date": lambda x: datetime.fromtimestamp(x / 1000).isoformat(),
        },
        "max": {
            "date": lambda x: datetime.fromtimestamp(x / 1000).isoformat(),
        },
    }

    def __init__(
        self,
        db_config: dict,
        auth_request: dict,
        patch: Dispatcher,
        prefix: str = "",
        max_connection_attempts: int = 10,
        connection_attempt_time: int = 30,
        thread_count: int = 8,
        queue_size: int = 8,
        min_chunk_size: int = 3e3,
        is_dev: bool = False
    ):
        # self.els_client = els_client
        self.db_config = db_config
        self.els_client = OpenSearch(**self.db_config)
        self.auth_request = auth_request
        self.mutex = Lock()
        self.last_refresh_dtime = datetime.now()
        self.token_expiration_time_sec = 300

        self.patch = patch
        self.prefix = prefix
        self.max_connection_attempts = max_connection_attempts
        self.connection_attempt_time = connection_attempt_time
        self.thread_count = thread_count
        self.queue_size = queue_size
        self.min_chunk_size = min_chunk_size
        self._is_dev = is_dev

    def _is_token_expired(self) -> bool:
        time_diff = datetime.now() - self.last_refresh_dtime
        # FIXME: use something sensible
        return time_diff.total_seconds() >= (self.token_expiration_time_sec - 5)

    def _refresh_token(self):
        if self._is_dev:
            self.db_config["headers"]["Authorization"] = "Bearer Token"
            return

        for _ in range(self.max_connection_attempts):
            self.patch.local.info("Refreshing access token...")
            try:
                response = requests.post(**self.auth_request)
                if response.status_code == 200:
                    response_json = response.json()
                    token = response_json["access_token"]
                    if "expires_at" in response_json:
                        self.token_expiration_time_sec = response_json["expires_at"]

                    self.last_refresh_dtime = datetime.now()
                    self.db_config["headers"]["Authorization"] = f"Bearer {token}"
                    self.els_client = OpenSearch(**self.db_config)
                    return
                else:
                    self.patch.local.warning(
                        f"Refresh request failed with HTTP {response.status_code} - {response.text}"
                    )
            except Exception as e:
                self.patch.local.warning(f"Unexpected error when refreshing access token: {e}")

            time.sleep(1)  # FIXME: use something sensible

    def _check_token(self):
        # We update our metrics on every connection to OpenSearch
        ping_prometheus(self.patch)
        # We check concurrently to avoid locking too often
        if self._is_token_expired():
            with self.mutex:
                # We check again since a different thread might have taken the lock
                # and updated the token before us
                if self._is_token_expired():
                    self._refresh_token()

    def connect(self):
        self.patch.local.info("Connecting to OpenSearch...")
        self._refresh_token()
        for i in range(self.max_connection_attempts):
            try:
                self.patch.local.info(self.els_client.count(index = f"{self.prefix}*"))
                self.patch.local.info("Successfully connected to OpenSearch")
                return
            except Exception as e:
                self.patch.local.warning(f"Failed to connect to OpenSearch: {e}")

            time.sleep(self.connection_attempt_time)

        raise ConnectionError(
            f"Unable to connect to OpenSearch after {self.max_connection_attempts} attempts."
        )

    def source(self, path: Path) -> list[Path]:
        return [
            Path(index)
            for index in self.els_client.indices.get_alias("*")
        ]

    def upload(self, src: PathSpec, dst: PathSpec) -> PathSpec:
        self._check_token()

        with DataStreamer.from_path(src.path, patch = self.patch) as streamer:
            formatter = streamer.formatter()
            index = f"{self.prefix}{_path_to_els_index(dst.path)}"

            if self.exists(f"{index}*"):
                self.patch.local.info(f"Index \"{index}\" already exists, trying to delete...")
                if not self.delete(f"{index}*"):
                    self.patch.local.warning(f"Failed to delete index \"{index}\"")

            self.create(index, formatter.schema())
            try:
                deque(parallel_bulk(
                    self.els_client,
                    actions = formatter.rows(),
                    index = index,
                    chunk_size = self.min_chunk_size,
                    max_chunk_bytes = 10e6,
                    thread_count = self.thread_count,
                    queue_size = self.queue_size
                ), maxlen = 0)
            except Exception as e:
                self.delete(index)
                raise e  # We raise it again so it gets handled down the line

            return PathSpec(name = Path(index), path = Path(index))

    def create(self, name: str, schema: dict[str,str], *args, **kwargs):
        self._check_token()
        return self.els_client.indices.create(
            name,
            *args,
            body = {
                "mappings": {
                    "properties": {
                        key: {"type": val}
                        for key, val in schema.items()
                    }
                }
            },
            **kwargs
        )

    def update_meta(self, index: Path|str, aggregations: list[str]|None = None):
        index = str(index)
        if aggregations is None:
            aggregations = ELSDriver.DEFAULT_AGGREGATIONS

        mapping = self.els_client.indices.get_mapping(index = index)
        properties = mapping[index]["mappings"]["properties"]

        agg_query = {}
        for field, options in properties.items():
            if options["type"] in ELSDriver.TYPES_TO_AGGREGATE:
                for aggregation in aggregations:
                    agg_query[f"{aggregation}-{field}"] = {aggregation: {"field": field}}

        response = self.els_client.search(
            index = index,
            body = {"aggs": agg_query}
        )

        col_meta = {}
        for agg_key, agg_val in response["aggregations"].items():
            agg_name, col_name = agg_key.split("-", maxsplit = 1)

            col_type = properties[col_name]["type"]
            if col_name not in col_meta:
                col_meta[col_name] = {"type": col_type, "meta": {}}

            value = agg_val["value"]
            if value is None:
                self.patch.local.warning(
                    f"[index {index}] Aggregation \"{agg_name}\" of column \"{col_name}\" "
                    f"returned None"
                )
                value = "null"
            elif agg_name in ELSDriver.AGG_CONVERTERS:
                try:
                    agg_converters = ELSDriver.AGG_CONVERTERS[agg_name]
                    if col_type in agg_converters:
                        value = agg_converters[col_type](value)
                except Exception as e:
                    self.patch.local.warning(
                        f"[index {index}] Failed to convert aggregation \"{agg_name}\" "
                        f"of column \"{col_name}\" to desired format: {e}"
                    )

            col_meta[col_name]["meta"][agg_name] = str(value)

        self._check_token()
        self.els_client.indices.put_mapping(
            index = index,
            body = {"properties": col_meta}
        )

    def exists(self, path: Path) -> bool:
        try:
            self._check_token()
            return self.els_client.indices.exists(index = str(path))
        except Exception:
            return False

    def delete(self, path: Path) -> bool:
        try:
            self._check_token()
            resp = self.els_client.indices.delete(index = str(path))
            return resp["acknowledged"]
        except Exception:
            return False
