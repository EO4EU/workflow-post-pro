import logging
from pathlib import Path
from eo4eu_comm_utils.format import get_default_logging_config
from eo4eu_data_utils.config import ConfigBuilder, Try


config_builder = ConfigBuilder(
    logger      = logging.getLogger("app.logger"),
    is_dev      = Try.option("pp_is_dev").default(False).to_bool(),
    debug       = Try.option("debug").default(Try.parent("is_dev")),
    level       = Try.parent("debug").ifelse(logging.DEBUG, logging.INFO),
    namespace   = Try.cfgmap("eo4eu", "namespace"),
    environment = Try.option("app", "environ").default("unknown"),
    post_pro    = Try.cfgmap("eo4eu", "POST_PRO"),
    kafka_ibs   = Try.cfgmap("kafka", "internal_bootstrap_servers"),
    boto = {
        "region_name":           Try.cfgmap("s3-access", "region_name"),
        "endpoint_url":          Try.cfgmap("s3-access", "endpoint_url"),
        "aws_access_key_id":     Try.secret("s3-access-scr", "aws_access_key_id"),
        "aws_secret_access_key": Try.secret("s3-access-scr", "aws_secret_access_key"),
    },
    s3 = {
        "bucket":     Try.cfgmap("eo4eu", "s3-bucket-name"),
        "log_bucket": "component-logs",
    },
    consumer = {
        "topics": Try.parent("topics", "input").apply(lambda topic: [topic]),
        "config": {
            "bootstrap.servers": Try.parent("kafka_ibs"),
            "client.id": "eo4eu-post-pro",
            "api.version.fallback.ms": 0,
            "group.id": "eo4eu-post-pro",
            'enable.auto.commit': True,
            "auto.offset.reset": "earliest"
        }
    },
    producer = {
        "topic": None,
        "config": {
            "bootstrap.servers": Try.parent("kafka_ibs"),
            "client.id": "eo4eu",
            "api.version.fallback.ms": 0,
        },
    },
    opensearch = {
        "config": {
            "hosts": Try.cfgmap("eo4eu", "opensearch_url")
                        .default(Try.parent("environment")
                                    .apply(lambda env: env == "prod")
                                    .ifelse("cineca-eo4eu-ope-opensearch-cluster",
                                            "wekeo2-eo4eu-dev-opensearch-cluster")
                                    .format("https://{}.opensearch-system.svc.cluster.local:9200"))
                        .apply(lambda host: [host]),
            "timeout": 1000,
            "headers": {"Authorization": ""},
            "retry_on_timeout": True,
            "max_retries": 5,
            "use_ssl": False,
            "verify_certs": False,
            "ssl_show_warn": False,
            "pool_maxsize": 10,
        },
        "auth_request": {
            "url": Try.cfgmap("eo4eu", "opensearch_auth_url")
                      .default(Try.parent("environment")
                                  .apply(lambda env: env == "prod")
                                  .ifelse("auth.apps.eo4eu.eu/auth/realms/EO4EU",
                                          "keycloak-dev.internal.eo4eu.eu/realms/eo4eu")
                                  .format("https://{}/protocol/openid-connect/token")),
            "data": {
                "grant_type":    "client_credentials",
                "scope":         "openid profile email groups roles",
                "client_id":     Try.secret("els-access-scr", "username"),
                "client_secret": Try.secret("els-access-scr", "password"),
            }
        }
    },
    topics = {
        "input":  Try.parent("post_pro").format("{}_in").into_cfgmap("eo4eu"),
        "output": Try.parent("post_pro").format("{}_out").into_cfgmap("eo4eu"),
        "ar":     Try.cfgmap("eo4eu", "AR_XR").format("{}_in").into_cfgmap("eo4eu").default(None),
        "cf":     Try.cfgmap("eo4eu", "CF").format("{}_in").into_cfgmap("eo4eu").default(None),
    },
    topic_meta = {
        "add_ar": Try.parent("topics", "ar").apply(lambda topic: topic is not None),
        "add_cf": Try.parent("topics", "cf").apply(lambda topic: topic is not None),
    },
    local = {
        "download_dir": Path("download_dir").absolute(),
        "storage_dir":  Path("storage_dir").absolute(),
    },
    logging = {
        "dir":  Try.option("log_dir").default(Path("logs").absolute()),
    },
)

init_config_builder = ConfigBuilder(
    logging = {
        "dir":  Try.option("log_dir").default(Path("logs").absolute()),
        "kwargs": {
            "log_file":  Try.option("log_file").default(Path("logs/post_pro.log").absolute()),
            "verbosity": Try.option("debug").to_bool().default(False).ifelse(2, 0),
            "level":     Try.option("level_str").default("INFO"),
        },
        "level":     Try.option("level").to_int().default(logging.INFO),
    },
    version = Try.option("app", "version").default("unknown"),
    environ = Try.option("app", "environ").default("unknown"),
)

def get_logging_config(debug: bool = False):
    verbosity = 0
    if debug:
        verbosity = 2
    return get_default_logging_config(verbosity)


es_logger = logging.getLogger("opensearch")
es_logger.setLevel(logging.WARNING)
