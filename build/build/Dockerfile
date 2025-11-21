ARG BASE_TAG=dev
FROM registry.apps.eo4eu.eu/eo4eu/eo4eu-provision-handler/post-pro/base:${BASE_TAG}

ARG BASE_TAG
ENV APP_ENVIRON=${BASE_TAG}
ARG APP_VERSION
ENV APP_VERSION=${APP_VERSION}

WORKDIR /app

COPY post_pro post_pro

CMD [ "python3", "-m", "post_pro.app" ]
