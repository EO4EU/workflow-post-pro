.PHONY: image image_base debug debug_base major minor patch dev push ver

BDIR = build
LDIR = ../../../utils
LCDIR = $(BDIR)/libs
LOCKDIR = $(BDIR)/.lockfiles

BRANCH = $(shell git rev-parse --abbrev-ref HEAD)
TAG = $(shell [ $(BRANCH) = "main" ] && printf prod || printf dev)
IMAGE_LOCK = $(LOCKDIR)/image_$(TAG).lock
BASE_LOCK = $(LOCKDIR)/base_$(TAG).lock
DEBUG_LOCK = $(LOCKDIR)/debug.lock
DEBUG_BASE_LOCK = $(LOCKDIR)/debug_base.lock
VERSION_FILE = $(BDIR)/VERSION.txt

REG_ENDPOINT = registry.apps.eo4eu.eu/eo4eu/eo4eu-provision-handler/post-pro

image: $(IMAGE_LOCK)
image_base: $(BASE_LOCK)
debug: $(DEBUG_LOCK)
debug_base: $(DEBUG_BASE_LOCK)

$(BASE_LOCK): $(BDIR)/Dockerfile.base $(BDIR)/requirements.txt
	docker build -t $(REG_ENDPOINT)/base:$(TAG) \
				 -f $(BDIR)/Dockerfile.base .
	touch $@

$(IMAGE_LOCK): $(BASE_LOCK) ./post_pro/* $(BDIR)/Dockerfile $(VERSION_FILE)
	docker build -t $(REG_ENDPOINT):$(TAG) \
				 --build-arg BASE_TAG=$(TAG) \
				 --build-arg APP_VERSION=$(shell eo-semver get -f $(VERSION_FILE)) \
				 -f $(BDIR)/Dockerfile .
	touch $@

$(DEBUG_BASE_LOCK): $(BDIR)/Dockerfile.debug_base
	mkdir -p $(LCDIR)/eo4eu-base-utils $(LCDIR)/eo4eu-comm-utils $(LCDIR)/eo4eu-data-utils
	cp -r $(LDIR)/eo4eu-base-utils/eo4eu_base_utils $(LCDIR)/eo4eu-base-utils
	cp $(LDIR)/eo4eu-base-utils/pyproject.toml $(LCDIR)/eo4eu-base-utils
	cp -r $(LDIR)/eo4eu-comm-utils/eo4eu_comm_utils $(LCDIR)/eo4eu-comm-utils
	cp $(LDIR)/eo4eu-comm-utils/pyproject.toml $(LCDIR)/eo4eu-comm-utils
	cp -r $(LDIR)/eo4eu-data-utils/eo4eu_data_utils $(LCDIR)/eo4eu-data-utils
	cp $(LDIR)/eo4eu-data-utils/pyproject.toml $(LCDIR)/eo4eu-data-utils
	docker build -t $(REG_ENDPOINT)/base:debug \
				 -f $(BDIR)/Dockerfile.debug_base .
	touch $@

$(DEBUG_LOCK): $(DEBUG_BASE_LOCK) ./post_pro/* $(BDIR)/Dockerfile.debug $(VERSION_FILE) $(LDIR)/eo4eu-base-utils $(LDIR)/eo4eu-comm-utils $(LDIR)/eo4eu-data-utils
	mkdir -p $(LCDIR)/eo4eu-base-utils $(LCDIR)/eo4eu-comm-utils $(LCDIR)/eo4eu-data-utils
	cp -r $(LDIR)/eo4eu-base-utils/eo4eu_base_utils $(LCDIR)/eo4eu-base-utils
	cp $(LDIR)/eo4eu-base-utils/pyproject.toml $(LCDIR)/eo4eu-base-utils
	cp -r $(LDIR)/eo4eu-comm-utils/eo4eu_comm_utils $(LCDIR)/eo4eu-comm-utils
	cp $(LDIR)/eo4eu-comm-utils/pyproject.toml $(LCDIR)/eo4eu-comm-utils
	cp -r $(LDIR)/eo4eu-data-utils/eo4eu_data_utils $(LCDIR)/eo4eu-data-utils
	cp $(LDIR)/eo4eu-data-utils/pyproject.toml $(LCDIR)/eo4eu-data-utils
	docker build -t $(REG_ENDPOINT):debug \
				 --build-arg BASE_TAG=$(TAG) \
				 --build-arg APP_VERSION=$(shell eo-semver get -f $(VERSION_FILE)) \
				 -f $(BDIR)/Dockerfile.debug .
	touch $@

major:
	@eo-semver inc -f $(VERSION_FILE) -fmt "%s\n" -p 0

minor:
	@eo-semver inc -f $(VERSION_FILE) -fmt "%s\n" -p 1

patch:
	@eo-semver inc -f $(VERSION_FILE) -fmt "%s\n" -p 2

dev:
	@eo-semver inc -f $(VERSION_FILE) -fmt "%s\n" -p dev

ver:
	@eo-semver get -f $(VERSION_FILE) -fmt "%s\n"

push:
	docker push $(REG_ENDPOINT):$(TAG)
