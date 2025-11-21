import json
import shutil
import logging
import traceback
from pathlib import Path
from eo4eu_base_utils.typing import Self
from eo4eu_base_utils.unify import overlay
from eo4eu_data_utils.config import Config
from eo4eu_comm_utils.comms import Dispatcher
from eo4eu_data_utils.stream import Stream, S3Driver
from eo4eu_comm_utils.kafka import KafkaProducer, KafkaConsumer

from .pipeline import get_pipeline
from .elasticsearch import ELSDriver
from .dispatcher import get_dispatcher, ping_prometheus, Metric


class PostProcessorExecution:
    def __init__(
        self,
        consumer: KafkaConsumer,
        els_driver: ELSDriver,
        s3_driver: S3Driver,
        s3_log_driver: S3Driver,
        dispatcher: Dispatcher,
        config: Config,
    ):
        self.consumer = consumer
        self.els_driver = els_driver
        self.s3_driver = s3_driver
        self.s3_log_driver = s3_log_driver
        self.dispatcher = dispatcher
        self.config = config

    @classmethod
    def from_config(cls, config: Config) -> Self:
        consumer = KafkaConsumer(**config.consumer.to_dict())
        producer = KafkaProducer(**config.producer.to_dict())

        dispatcher = get_dispatcher(
            producer = producer,
            namespace = config.namespace,
            logger = config.logger,
            debug = config.debug,
            wfe_node_id = config.post_pro,
            topics = {
                "output": config.topics.output,
                "ar":     config.topics.ar,
                "cf":     config.topics.cf,
            }
        )
        ping_prometheus(dispatcher)

        s3_driver = S3Driver(
            config = config.boto.to_dict(),
            bucket = config.s3.bucket
        )
        s3_log_driver = S3Driver(
            config = config.boto.to_dict(),
            bucket = config.s3.log_bucket
        )

        # els_client = Elasticsearch(**config.elasticsearch.to_dict())
        els_driver = ELSDriver(
            db_config = config.opensearch.config.to_dict(),
            auth_request = config.opensearch.auth_request.to_dict(),
            patch = dispatcher,
            prefix = f"workflow-{config.namespace}-",
            is_dev = config.is_dev,
        )

        return PostProcessorExecution(
            consumer = consumer,
            els_driver = els_driver,
            s3_driver = s3_driver,
            s3_log_driver = s3_log_driver,
            dispatcher = dispatcher,
            config = config
        )

    def __call__(self, msg: str):
        try:
            # self.dispatcher.prom.add(Metric.INCOMING_MSG)
            self.dispatcher.prom.send(Metric.START, value = 1)
            self.dispatcher.all_logs.start("Data Output started")
            pipeline = get_pipeline(
                s3_driver    = self.s3_driver,
                els_driver   = self.els_driver,
                download_dir = self.config.local.download_dir,
                storage_dir  = self.config.local.storage_dir,
                patch        = self.dispatcher,
                add_ar       = self.config.topic_meta.add_ar,
                add_cf       = self.config.topic_meta.add_cf,
                message      = self._get_message(msg),
            )

            pipeline.exec()
            self.dispatcher.all_logs.success("Data Output finished successfully")
        except Exception as e:
            self.dispatcher.local.critical(f"Unexpected error: {e}")
            self.dispatcher.monitor.critical("Internal error", verbose_description = traceback.format_exc())
        finally:
            self._cleanup()

    def consume(self):
        self.consumer.consume(self)

    def _get_message(self, msg: str):
        message = {}
        try:
            message = json.loads(msg)
        except Exception as e:
            self.dispatcher.local.warning(f"message {msg} is not valid JSON: {e}")

        default_msg = {
            "previous_component_end": "True",
            "S3_bucket_desc": {"folder": "source"},
            "els": {"els_desc": "to be inserted later"},
            "dataset_meta_info": {"meta_information": []},
        }

        # Who knows how stupid the incoming message might be
        result = overlay(default_msg, message)
        if not isinstance(result["dataset_meta_info"], dict):
            result["dataset_meta_info"] = {}
        if "meta_information" not in result["dataset_meta_info"]:
            result["dataset_meta_info"]["meta_information"] = []
        elif not isinstance(result["dataset_meta_info"]["meta_information"], list):
            result["dataset_meta_info"]["meta_information"] = []
        return result

    def _cleanup(self):
        self.config.logger.info("Uploading log files...")
        (Stream()
            .ls(src = self.config.logging.dir)
            .rename()
            .upload(
                self.s3_log_driver,
                f"{self.config.environment}/{self.config.namespace}"
            )
            .exec()
        )

        for _, directory in self.config.local.items():
            if directory.exists():
                shutil.rmtree(directory)
