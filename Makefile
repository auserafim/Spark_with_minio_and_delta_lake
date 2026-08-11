.PHONY: build up init validate demo test shell logs histories cdf silver bronze reset down
DOCKER_CONTEXT ?= default
DC = docker --context $(DOCKER_CONTEXT) compose
build:
	$(DC) build
up:
	$(DC) up -d --wait
init:
	$(DC) run --rm mc
validate:
	$(DC) exec -T spark /opt/spark/bin/spark-submit /app/src/validate_stack.py
demo:
	POC_DOCKER_CONTEXT=$(DOCKER_CONTEXT) ./scripts/demo.sh
test:
	$(DC) exec -T spark /opt/spark/bin/spark-submit /app/tests/test_poc.py
shell:
	$(DC) exec spark /bin/bash
logs:
	$(DC) logs -f
histories:
	$(DC) exec -T spark /opt/spark/bin/spark-submit /app/src/show_history.py
cdf:
	$(DC) exec -T spark /opt/spark/bin/spark-submit /app/src/show_cdf.py
silver:
	$(DC) exec -T spark /opt/spark/bin/spark-submit /app/src/show_silver.py
bronze:
	$(DC) exec -T spark /opt/spark/bin/spark-submit /app/src/show_bronze.py
reset:
	POC_DOCKER_CONTEXT=$(DOCKER_CONTEXT) ./scripts/reset.sh
down:
	$(DC) down --remove-orphans
