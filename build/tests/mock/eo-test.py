import os
import json
from pathlib import Path
from pprint import pprint
from eo4eu_meta_utils.test import (
    Recipe,
    TestConfig,
)


def _make_post_pro_recipe(
    name: str,
    add_cf: bool = True,
    add_ar: bool = True,
    tiff_file_names: list[str]|None = None,
    meta_information: list[dict[str,str]]|None = None
):
    if tiff_file_names is None:
        tiff_file_names = []
    if meta_information is None:
        meta_information = []

    post_pro_in = f"post_pro_in-{name}"
    post_pro_out = f"post_pro_out-{name}"
    ar_xr_in = f"ar_xr_in-{name}"
    cf_in = f"cf_in-{name}"

    default_msg = {
        "previous_component_end": "True",
        "S3_bucket_desc":         {"folder": "source"},
        "els":                    {"els_desc": None},
        "dataset_meta_info":      {"meta_information": None},
    }
    output_value = default_msg | {
        "dataset_meta_info": {
            "meta_information": meta_information
        }
    }
    outputs = {post_pro_out: output_value}
    if add_cf:
        outputs[cf_in] = output_value
    if add_ar:
        outputs[ar_xr_in] = default_msg | {
            "tiff_file_names": tiff_file_names
        }

    return Recipe(
        name = name,
        image = "registry.apps.eo4eu.eu/eo4eu/eo4eu-provision-handler/post-pro:dev",
        configs = {
            "configmaps/kafka/internal_bootstrap_servers": "kafka:29092",
            "configmaps/eo4eu/namespace":                  name,
            # "configmaps/eo4eu/s3-bucket-name":             f"test_post_pro-{name}",
            "configmaps/eo4eu/s3-bucket-name":             f"apollo-test",
            # "configmaps/eo4eu/s3-bucket-name":             f"69b08bb0-1200-48c9-8df0-75076d0dcfdd",
            "configmaps/eo4eu/POST_PRO":                   "POST_PRO",
            "configmaps/eo4eu/AR_XR":                      "AR_XR",
            "configmaps/eo4eu/CF":                         "CF",
            "configmaps/eo4eu/POST_PRO_in":                post_pro_in,
            "configmaps/eo4eu/POST_PRO_out":               post_pro_out,
            "configmaps/eo4eu/AR_XR_in":                   ar_xr_in,
            "configmaps/eo4eu/CF_in":                      cf_in,
            "configmaps/eo4eu/opensearch_url":             "opensearch",
        },
        secrets = {
            "configmaps/s3-access/region_name":            "s3_region_name",
            "configmaps/s3-access/endpoint_url":           "s3_endpoint_url",
            "secrets/s3-access-scr/aws_access_key_id":     "aws_access_key_id",
            "secrets/s3-access-scr/aws_secret_access_key": "aws_secret_access_key",
            "secrets/els-access-scr/username":             "elastic_username",
            "secrets/els-access-scr/password":             "elastic_password",
        },
        env = {
            "HOSTNAME": f"post_pro-{name}",
            "PP_IS_DEV": "true",
            # "DEBUG": "true",
        },
        inputs = {
            post_pro_in: {
                "previous_component_end": "True",
                "S3_bucket_desc": {"folder": "source"},
                "els": {"els_desc": "to be inserted later"},
                "dataset_meta_info": {"meta_information": []},
            }
        },
        outputs = outputs,
        depends_on = {
            f"opensearch": {"condition": "service_healthy"}
        },
        networks = [
            "default",
        ],
    )


insitu_cols = ["X", "Y", "OBJECTID", "STARTDATE", "TmSTARTDAT", "FINISHDATE", "TmFINISHDA", "EXACTDATE", "PARTMONTH", "LOCNAME", "AREAHA", "LOCRELIAB", "COUNTRYID", "LOCUSTID", "REPORTID", "ACOMMENT", "LOCPRESENT", "SPECIESQRY", "CONFIRMATN", "BREEDING", "REPRELIAB", "SHPMINDSQM", "SHPMAXDSQM", "SHPMINDSIT", "SHPMAXDSIT", "SHPDENISOL", "SHPDENSCAT", "SHPDENGRP", "SHPDENUNK", "SHPSC", "SHPSCCAT", "SHPMATEGG", "SHPMATHAT", "SHPMATINS1", "SHPMATINS2", "SHPMATINS3", "SHPMATINS4", "SHPMATINS5", "SHPMATINS6", "SHPMATFLED", "SHPMATUNK", "SHPCOLGN", "SHPCOLGNYL", "SHPCOLGNBK", "SHPCOLYLBK", "SHPCOLBK", "SHPAPPSOL", "SHPAPPTRAN", "SHPAPPGREG", "SHPAPPUNK", "GHPMINDSQM", "GHPMAXDSQM", "GHPMINDSIT", "GHPMAXDSIT", "GHPDENLOW", "GHPDENMED", "GHPDENHI", "GHPDENUNK", "GHPSC", "GHPSCCAT", "GHPMATEGG", "GHPMATHAT", "GHPMATINS1", "GHPMATINS2", "GHPMATINS3", "GHPMATINS4", "GHPMATINS5", "GHPMATINS6", "GHPMATFLED", "GHPMATUNK", "GHPCOLGN", "GHPCOLYLBK", "GHPCOLBK", "GHPMINAHA", "GHPMAXAHA", "GHPARVSML", "GHPARSML", "GHPARMED", "GHPARLGE", "GHPARVLGE", "GHPARUNK", "SADMINDHA", "SADMAXDHA", "SADDENISOL", "SADDENSCAT", "SADDENGRP", "SADDENUNK", "SADSC", "SADSCCAT", "SADMATIMMA", "SADMATMATG", "SADMATMAT", "SADMATCOP", "SADMATLAY", "SADMATUNK", "SADCOLGN", "SADCOLYLWG", "SADCOLRD", "SADCOLBN", "SADCOLGY", "SADAPPSOL", "SADAPPTRAN", "SADAPPGREG", "SADAPPUNK", "GADMINDHA", "GADMAXDHA", "GADDENLOW", "GADDENMED", "GADDENHI", "GADDENUNK", "GADSC", "GADSCCAT", "GADMATIMMA", "GADMATMATG", "GADMATMAT", "GADMATCOP", "GADMATLAY", "GADMATUNK", "GADCOLYL", "GADCOLRD", "GADMINASKM", "GADMAXASKM", "GADARVSML", "GADARSML", "GADARMED", "GADARLGE", "GADARVLGE", "GADARUNK", "GADFLYFROM", "GADFLYTO", "GADHTLOW", "GADHTMED", "GADHTHI", "GADHTUNK", "CTLSTDATE", "CTLFNDATE", "CTLEXACT", "CTLPTMONTH", "CTLPESTIC", "CTLAPPRAT", "CTLAPPRATU", "CTLQTY", "CTLQTYU", "CTLARTREA", "CTLARTREAU", "CTLAPPHAND", "CTLAPPVEHI", "CTLAPPAIR", "CTLAPPMECH", "CTLAPPUNK", "CTLESTKILL", "CAT"]

fusion_cols = ["start_date", "end_date", "kde", "xy_coordinates"]

CONFIG = TestConfig(
    recipes = [
        _make_post_pro_recipe(
            name = "base",
            add_cf = True,
            add_ar = True,
            tiff_file_names = [
                "ivi_fusion_folder/T32SQF_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T32SQG_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T32SQH_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33STA_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33STB_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33STC_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33SUA_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33SUB_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33SUC_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33SVA_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33SVB_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33SVC_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33SWA_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33SWB_resampled_B02B03B04.tiff",
                "ivi_fusion_folder/T33SWC_resampled_B02B03B04.tiff"
            ],
            meta_information = [{
                "name": "Post Processor",
                "path": "",
                "type": ["_doc"],
                "metadata": [
                    {
                        "index": "".join([c.lower() for c in path if c.isalnum()]),
                        "ProductID": Path(path).name,
                        "path": path,
                        "columns": columns
                    }
                    for path, columns in [
                        ("INSITU/Bands.csv", insitu_cols),
                        ("INSITU/Hoppers.csv", insitu_cols),
                        ("fusion.tar.gz/INSITU/Bands.csv", insitu_cols),
                        ("fusion.tar.gz/INSITU/Hoppers.csv", insitu_cols),
                        ("fusion_folder/test.csv", fusion_cols),
                        ("fusion_folder/val.csv", fusion_cols),
                        ("fusion_folder/train.csv", fusion_cols),
                        ("fusion.tar.gz/fusion_folder/test.csv", fusion_cols),
                        ("fusion.tar.gz/fusion_folder/val.csv", fusion_cols),
                        ("fusion.tar.gz/fusion_folder/train.csv", fusion_cols),
                    ]
                ]
            }],
        ),
        # _make_post_pro_recipe(
        #     name = "uc5",
        #     add_cf = True,
        #     add_ar = True,
        #     tiff_file_names = [
        #         "ivi_fusion_folder/T32SQF_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T32SQG_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T32SQH_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33STA_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33STB_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33STC_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33SUA_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33SUB_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33SUC_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33SVA_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33SVB_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33SVC_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33SWA_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33SWB_resampled_B02B03B04.tiff",
        #         "ivi_fusion_folder/T33SWC_resampled_B02B03B04.tiff"
        #     ],
        #     meta_information = [{
        #         "name": "Post Processor",
        #         "path": "",
        #         "type": ["_doc"],
        #         "metadata": [
        #             {
        #                 "index": "".join([c.lower() for c in path if c.isalnum()]),
        #                 "ProductID": Path(path).name,
        #                 "path": path,
        #                 "columns": columns
        #             }
        #             for path, columns in [
        #                 ("INSITU/Bands.csv", insitu_cols),
        #                 ("INSITU/Hoppers.csv", insitu_cols),
        #                 ("fusion.tar.gz/INSITU/Hoppers.csv", insitu_cols),
        #                 ("fusion.tar.gz/INSITU/Hoppers.csv", insitu_cols),
        #                 ("fusion_folder/test.csv", fusion_cols),
        #                 ("fusion_folder/val.csv", fusion_cols),
        #                 ("fusion_folder/train.csv", fusion_cols),
        #                 ("fusion.tar.gz/fusion_folder/test.csv", fusion_cols),
        #                 ("fusion.tar.gz/fusion_folder/val.csv", fusion_cols),
        #                 ("fusion.tar.gz/fusion_folder/train.csv", fusion_cols),
        #             ]
        #         ]
        #     }],
        # )
    ],
    services = {
        "opensearch": {
            "image": "opensearchproject/opensearch:latest",
            "container_name": "opensearch",
            "hostname": "opensearch",
            "environment": [
                "cluster.name=opensearch-cluster",
                "node.name=opensearch",
                "discovery.seed_hosts=opensearch",
                "cluster.initial_cluster_manager_nodes=opensearch",
                "bootstrap.memory_lock=false",
                "OPENSEARCH_JAVA_OPTS=-Xms1024m -Xmx1024m",
                "DISABLE_INSTALL_DEMO_CONFIG=true",
                "OPENSEARCH_INITIAL_ADMIN_PASSWORD=${ELASTIC_PASSWORD}",
                "DISABLE_SECURITY_PLUGIN=true",
            ],
            "expose": ["9200", "9600"],
            "ulimits": {
                "nofile": {"soft": 65536, "hard": 65536},
            },
            "networks": ["default"],
            "mem_limit": 1073741824,
            "healthcheck": {
                "retries": 10,
                "interval": "10s",
                "test": [
                    "CMD", "curl", "-X", "GET",
                    f"opensearch:9200/_cluster/health?wait_for_status=yellow&timeout=30s"
                ]
            },
        }
    },
    secrets = {
        name.lower(): {"environment": name}
        for name in [
            "S3_REGION_NAME",
            "S3_ENDPOINT_URL",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "ELASTIC_USERNAME",
            "ELASTIC_PASSWORD",
        ]
    },
)

