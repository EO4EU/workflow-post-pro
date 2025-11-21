import tomllib
import logging
import logging.config
from pathlib import Path
from importlib.metadata import version
from eo4eu_comm_utils.format import get_dual_logging_config

from .execution import PostProcessorExecution
from .config import config_builder, init_config_builder


logger = logging.getLogger("app.logger")
logger.setLevel(logging.INFO)
logging.basicConfig()


def _get_lib_ver(lib_name: str, toml_path: Path|str|None = None):
    if toml_path is None:
        toml_path = Path("/build").joinpath(lib_name, "pyproject.toml")
    elif isinstance(toml_path, str):
        toml_path = Path(toml_path)

    if toml_path.is_file():
        return tomllib.load(toml_path.open("rb"))["project"]["version"]
    else:
        return version(lib_name)


def _announce_topic(topic_name: str, topic: str|None):
    if topic is None:
        logger.info(f"Ignoring {topic_name}")
    else:
        logger.info(f"Found {topic_name}:\t{topic}")


def run():
    init_config = None
    try:
        init_config = init_config_builder.use_env().build()
        init_config.logging.dir.mkdir(parents = True, exist_ok = True)
    except Exception as e:
        logger.critical(str(e))
        return

    logging.config.dictConfig(
        get_dual_logging_config(**init_config.logging.kwargs.to_dict())
    )
    logger.setLevel(init_config.logging.level)
    logger.info(f"Configuring Post-Processor: version {init_config.version} - {init_config.environ}")
    logger.info(f"Built with eo4eu-base-utils version {_get_lib_ver('eo4eu-base-utils')}")
    logger.info(f"           eo4eu-comm-utils version {_get_lib_ver('eo4eu-comm-utils')}")
    logger.info(f"           eo4eu-data-utils version {_get_lib_ver('eo4eu-data-utils')}")
    logger.info(f"            confluent-kafka version {_get_lib_ver('confluent-kafka')}")
    logger.info(f"                      boto3 version {_get_lib_ver('boto3')}")

    config = None
    try:
        config = config_builder.use_files().use_env().build()
        logger.setLevel(config.level)
        for topic_name, topic in config.topics.items():
            _announce_topic(topic_name, topic)

        logger.info("Waiting for kafka message...")
    except Exception as e:
        logger.critical(str(e))
        return

    post_pro_exec = PostProcessorExecution.from_config(config)
    post_pro_exec.consume()


if __name__ == "__main__":
    run()
