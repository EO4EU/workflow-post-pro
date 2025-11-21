import re
import json
import copy
import functools
from enum import Enum
from pathlib import Path
from typing import Self
# from eo4eu_data_utils.pipeline import Action, ActionContext, Data, Pipeline, then
from eo4eu_comm_utils.comms import Dispatcher
from eo4eu_data_utils.helpers import attach, select
from eo4eu_data_utils.stream import Stream, Data, Action, PathSpec, S3Driver
from eo4eu_base_utils.typing import List, Any

from .elasticsearch import ELSDriver
# from .dispatcher import Metric


class FileKind(Enum):
    ARCH = 0
    DATA = 1
    META = 2
    TIFF = 3
    OTHER = 4

    @classmethod
    def from_pathspec(cls, pathspec: PathSpec) -> Self:
        return cls.from_path(pathspec.path)

    @classmethod
    def from_path(cls, path: Path) -> Self:
        try:
            extension = path.suffix
            # handle cases such as .tar.gz
            if len(path.suffixes) > 1 and path.suffixes[-2] == ".tar":
                extension = "".join(path.suffixes[-2:])

            if extension in {".tar", ".tar.gz", ".tar.br", ".tar.xz"}:
                return cls.ARCH

            if extension in {
                ".json", ".csv", ".xml", ".xls", ".xlsx", ".xlsb",
                ".xlsm", ".odf", ".ods", ".odt", ".dbf"
            }:
                if re.match(r"(.*\-)?meta.*\.json", path.name):
                    return cls.META
                return cls.DATA

            if extension in {".tiff", ".tif"}:
                return cls.TIFF
        except Exception as e:
            pass

        return cls.OTHER


def _get_filekind(ps):
    kind = FileKind.from_pathspec(ps)
    print(f"\"{ps.path}\":: {kind}")
    return kind


class MessageOut(Action):
    def __init__(
        self,
        dispatcher: Dispatcher,
        comm: Dispatcher,
        msg: dict
    ):
        self._dispatcher = dispatcher
        self._comm = comm
        self._msg = copy.deepcopy(msg)

    def act(self, input: Data) -> Data:
        self._msg["dataset_meta_info"]["meta_information"].append({
            "name": "Post Processor",
            "path": "",
            "type": ["_doc"],
            "metadata": [
                {
                    "index":     str(pathspec.path),
                    "ProductID": pathspec.name.name,
                    "filepath":  str(pathspec.name),
                }
                for pathspec in input
            ],
        })
        self._comm.send(json.dumps(self._msg))
        # self._dispatcher.prom.add(Metric.OUTGOING_MSG)
        return input


class MessageAR(Action):
    def __init__(self, dispatcher: Dispatcher, msg: dict):
        self._dispatcher = dispatcher
        self._msg = copy.deepcopy(msg)

    def act(self, input: Data) -> Data:
        self._msg["tiff_file_names"] = [str(ps.path) for ps in input]
        self._dispatcher.ar.send(json.dumps(self._msg))
        # self._dispatcher.prom.add(Metric.OUTGOING_MSG)
        return Data.empty()


class UpdateMeta(Action):
    def __init__(self, driver: ELSDriver, dispatcher: Dispatcher):
        self._driver = driver
        self._dispatcher = dispatcher

    def act(self, input: Data) -> Data:
        for data_path in input:
            index = data_path.path()
            self._dispatcher.local.info(f"Updating {index}")
            try:
                self._driver.update_meta(index = index)
            except Exception as e:
                self._dispatcher.local.warning(
                    f"Failed to update metainfo for index {index}: {e}"
                )

        return input


def _update_meta(pathspec, els_driver, patch):
    patch.local.info(f"Updating {pathspec.path}")
    els_driver.update_meta(index = pathspec.path)
    return pathspec


class _NotificationCallback:
    def __init__(self, desc: str, patch: Dispatcher):
        self._desc = desc
        self._patch = patch

    def __call__(self, input: Data, passed: List[Any], failed: List[Any], item: Any):
        # the total number of items to be mapped
        _, total = input.warn_stats()

        message = f"{self._desc}: {len(passed)}/{total}"
        if len(failed) > 0:
            message = f"{message} Succeeded, {len(failed)}/{total} Failed"

        self._patch.monitor.info(message, overwrite = True)


def get_pipeline(
    s3_driver: S3Driver,
    els_driver: ELSDriver,
    download_dir: Path,
    storage_dir: Path,
    patch: Dispatcher,
    message: str,
    add_ar: bool = True,
    add_cf: bool = True,
):
    ar_stream = (Stream()
        .branch(select(kind = FileKind.TIFF), MessageAR(patch, message))
    )

    cf_stream = (Stream()
        .do(els_driver.connect)
        .do(patch.all_logs.infof("Fetching files..."))
        .filter(select(kind = {FileKind.DATA, FileKind.ARCH}))
        .download(
            s3_driver, download_dir,
            post_callback = _NotificationCallback("Fetching files", patch)
        )
        .warn(patch.local.warningf("Failed to download {}/{} files"))
        .unpack(storage_dir)
        .warn("Failed to unpack {}/{} files")
        .map(attach(kind = FileKind.from_pathspec), name = "detect file kind of")
        .filter(select(kind = FileKind.DATA))
        .do(patch.all_logs.infof("Uploading files..."))
        .upload(
            els_driver, "",
            post_callback = _NotificationCallback("Uploading files", patch)
        )
        .warn(patch.local.warningf("Failed to upload {}/{} files"))
        .map(
            functools.partial(
                _update_meta,
                els_driver = els_driver,
                patch = patch
            ),
            name = "update meta of"
        )
        .then(MessageOut(patch, patch.cd, message))
    )

    return (Stream()
        .ls(s3_driver)
        .map(attach(kind = FileKind.from_pathspec), name = "detect file kind for")
        .then_if(add_ar, ar_stream)
        .then_if(add_cf, cf_stream)
        .then(MessageOut(patch, patch.output, message))
    )
