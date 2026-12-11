# SPDX-License-Identifier: Apache-2.0
.PHONY: all lint test e2e build clean

all: lint test build

lint:
	shellcheck -x -S warning sinc install.sh scripts/*.sh tests/fakes/docker tests/fakes/curl

test:
	python3 -m unittest discover -s tests -t .
	bats scripts/test

# sinc on real Docker (tests/e2e.py). Needs Docker with 8 GB. DEMOS=all for every demo, or names.
DEMOS ?= orders
e2e: build
	SINC_E2E_DEMOS="$(DEMOS)" python3 -m unittest -v tests.e2e

build:
	bash scripts/build.sh

clean:
	rm -rf dist
