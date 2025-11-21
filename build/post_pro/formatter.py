import io
import csv
import time
import json
import copy
import logging
# import pandas
from datetime import datetime
from abc import ABC, abstractmethod
# from xml.etree import ElementTree
from enum import Enum
from pathlib import Path
# from dbfread import DBF
from eo4eu_base_utils.typing import Iterator, Any, Self
from eo4eu_comm_utils.comms import Dispatcher
from eo4eu_base_utils import if_none

from .dispatcher import ping_prometheus


DEFAULT_DATE_FORMATS = [
    "%Y-%m-%d",
    "%Y-%m-%d %H:%M:%S",
    "%Y/%m/%d %H:%M:%S+00",
]


def _fix_column_name(name: str) -> str:
    return (str(name)
        .replace("[", "(")
        .replace("]", ")")
    )


class DataType(Enum):
    NUM = "double"
    TEXT = "text"
    DATE = "date"
    BOOL = "boolean"
    NULL = "null"

    def __str__(self) -> str:
        return str(self.value)


class DataPoint:
    def __init__(self, value: Any, dtype: DataType):
        self.value = value
        self.dtype = dtype

    @classmethod
    def from_string(cls, value: str) -> Self:
        try:
            return DataPoint(float(value), DataType.NUM)
        except Exception:
            pass

        for fmt in DEFAULT_DATE_FORMATS:
            try:
                result = datetime.strptime(value, fmt).isoformat()
                return DataPoint(result, DataType.DATE)
            except Exception:
                pass

        return DataPoint(value, DataType.TEXT)

    @classmethod
    def infer(cls, value: Any) -> Self:
        if isinstance(value, str):
            return cls.from_string(value)
        if isinstance(value, int) or isinstance(value, float):
            return DataPoint(value, DataType.NUM)
        if isinstance(value, datetime):
            return DataPoint(value, DataType.DATE)

        try:
            return DataPoint(str(value), DataType.TEXT)
        except Exception as e:
            return DataPoint(None, DataType.NULL)


class DataFormatter(ABC):
    @abstractmethod
    def schema(self) -> dict[str,DataType]:
        return {}

    @abstractmethod
    def rows(self) -> Iterator[dict[str,Any]]:
        pass


class BaseFormatter(DataFormatter):
    def __init__(self, row_iter: Iterator[list[Any]], patch: Dispatcher | None = None):
        self._row_iter = row_iter
        if isinstance(row_iter, list):
            self._row_iter = row_iter.__iter__()
        self._schema = None
        self._header = None
        self._first_row = None
        self._patch = patch

    def schema(self) -> dict[str,DataType]:
        if self._schema is not None:
            return self._schema

        self._header = [
            _fix_column_name(title)
            for title in next(self._row_iter)
        ]
        self._first_row = [
            DataPoint.infer(field)
            for field in next(self._row_iter)
        ]
        if len(self._header) != len(self._first_row):
            raise ValueError("All rows must have the same number of records")

        self._schema = {
            key: str(val.dtype)
            for key, val in zip(self._header, self._first_row)
        }
        return self._schema

    def rows(self) -> Iterator[dict[str,Any]]:
        if self._first_row is None:
            self.schema()

        if self._patch is None:
            yield {
                key: point.value
                for key, point in zip(self._header, self._first_row)
            }

            for row in self._row_iter:
                yield {
                    key: DataPoint.infer(val).value
                    for key, val in zip(self._header, row)
                }
        else:
            ping_prometheus(self._patch)
            yield {
                key: point.value
                for key, point in zip(self._header, self._first_row)
            }

            for row in self._row_iter:
                ping_prometheus(self._patch)
                yield {
                    key: DataPoint.infer(val).value
                    for key, val in zip(self._header, row)
                }


class ReadCloser(ABC):
    @abstractmethod
    def read(self, size: int = -1) -> bytes:
        return b""

    @abstractmethod
    def close(self):
        pass


class DataStreamer:
    def __init__(self, file_obj: ReadCloser, formatter: DataFormatter):
        self._file_obj = file_obj
        self._formatter = formatter

    def formatter(self) -> DataFormatter:
        return self._formatter

    @classmethod
    def infer(cls, path: Path, file_obj: ReadCloser, **kwargs):
        ext = path.suffix
        formatter = None
        if ext == ".csv":
            formatter = BaseFormatter(
                csv.reader(io.TextIOWrapper(file_obj)),
                **kwargs
            )
        elif ext == ".json":
            json_obj = json.load(file_obj)
            if not isinstance(json_obj, list):
                raise ValueError("JSON data must be a list of records")

            formatter = BaseFormatter(json_obj, **kwargs)
        else:
            raise ValueError(f"Unsupported file format \"{ext}\"")

        return DataStreamer(file_obj, formatter)

    @classmethod
    def from_bytes(cls, path: Path, data: bytes, **kwargs) -> Self:
        return cls.infer(path, io.BytesIO(data), **kwargs)

    @classmethod
    def from_path(cls, path: Path, **kwargs) -> Self:
        return cls.infer(path, path.open("rb"), **kwargs)

    def __enter__(self):
        return self

    def __exit__(self, type, value, traceback):
        self._file_obj.close()
