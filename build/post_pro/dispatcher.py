import json
import time
import traceback
from logging import Logger
from enum import Enum
from eo4eu_comm_utils.kafka import KafkaProducer
from eo4eu_comm_utils.comms import (
    LogLevel,
    Dispatcher,
    LogComm,
    TopicComm,
    DummyComm,
    MonitoringComm,
)
from eo4eu_comm_utils.comms.prometheus import (
    Gauge,
    Counter,
    PrometheusComm,
)


class Metric(Enum):
    START = 0
    PING = 1
    # ERROR = 2
    # ELS_ERROR = 3
    # ELS_CONNECTION_ERROR = 4
    # ELS_UPLOAD = 5
    # INCOMING_MSG = 6
    # OUTGOING_MSG = 7


def _add_metrics(dispatcher: Dispatcher, level = None, *args, **kwargs):
    # We update the status with every communication (easy) 
    ping_prometheus(dispatcher)
    # if level in {LogLevel.ERROR, LogLevel.CRITICAL}:
    #     dispatcher.prom.add(Metric.ERROR)


def get_dispatcher(
    producer: KafkaProducer,
    namespace: str,
    logger: Logger,
    debug: bool,
    wfe_node_id: str,
    topics: dict[str,str|None]
) -> Dispatcher:
    result = Dispatcher(
        comms = dict(
            local = LogComm(logger = logger),
            monitor = MonitoringComm(
                producer = producer,
                component_name = wfe_node_id,
                workflow_name = namespace,
            ),
            prom = PrometheusComm({
                Metric.START: Gauge(
                    "workflow_step_started",
                    "1 if the component has received the kafka message to begin, 0 otherwise",
                    ["workflow_name", "node_id"],
                ).labels(namespace, wfe_node_id),
                Metric.PING: Gauge(
                    "workflow_last_activity_timestamp",
                    "UNIX timestamp of the last time this component did something of note",
                    ["workflow_name", "node_id"],
                ).labels(namespace, wfe_node_id),
            }),
        ),
        groups = {
            "all_logs": ["local", "monitor"],
        },
        callback = _add_metrics
    )

    result.prom.send(Metric.START, value = 0)
    # if debug:
    #     result.add_comm(name = "prom", comm = DummyComm())
    # else:
    #     result.add_comm(
    #         name = "prom",
    #         comm = PrometheusComm({
    #             Metric.START: Gauge(
    #                 "workflow_step_started",
    #                 "1 if the component has received the kafka message to begin, 0 otherwise",
    #                 ["workflow_name", "node_id"],
    #             ).labels(namespace, wfe_node_id),
    #             Metric.PING: Gauge(
    #                 "workflow_last_activity_timestamp",
    #                 "UNIX timestamp of the last time this component did something of note",
    #                 ["workflow_name", "node_id"],
    #             ).labels(namespace, wfe_node_id),
    #             Metric.ERROR: Counter(
    #                 "post_processor_total_errors",
    #                 "Total number of errors occurred"
    #             ),
    #             Metric.ELS_ERROR: Counter(
    #                 "post_processor_els_errors",
    #                 "Total number of errors occurred for els"
    #             ),
    #             Metric.ELS_CONNECTION_ERROR: Counter(
    #                 "post_processor_els_connection_error",
    #                 "Post Processor could not connect to els"
    #             ),
    #             Metric.ELS_UPLOAD: Counter(
    #                 "post_processor_files_uploaded_to_els",
    #                 "Total number of successful operations occurred"
    #             ),
    #             Metric.INCOMING_MSG: Counter(
    #                 "post_processor_kafka_messages_received",
    #                 "Total number of requests received"
    #             ),
    #             Metric.OUTGOING_MSG: Counter(
    #                 "post_processor_kafka_messages_dispatched",
    #                 "Total number of messages dispatched"
    #             ),
    #         })
    #     )

    for topic_name, topic in topics.items():
        if topic is None:
            continue
        result.add_comm(
            name = topic_name,
            comm = TopicComm(
                producer = producer,
                topic = topic,
                key = "eo4eu-post-pro",
            )
        )

    return result


def ping_prometheus(patch: Dispatcher):
    # patch.prom returns a dispatcher with the "prom" comm selected.
    # Since this function is in the dispatcher's callback, this creates
    # an infinite recursion situation. To avoid this, we get the comm
    # directly and act on it
    patch.get_comm("prom").send(Metric.PING, value = time.time())
