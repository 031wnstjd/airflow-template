SHELL := /bin/bash
PYTHONPATH := src

.PHONY: bootstrap build init up down logs test compile dag-list scaffold-analyses scaffold-from-configs

bootstrap:
	cp -n .env.example .env || true
	mkdir -p logs config plugins
	touch logs/.gitkeep config/.gitkeep plugins/.gitkeep

build:
	docker compose build

init:
	docker compose up airflow-init

up:
	docker compose up -d

down:
	docker compose down

logs:
	docker compose logs -f airflow-apiserver airflow-scheduler airflow-worker

test:
	PYTHONPATH=$(PYTHONPATH) pytest

compile:
	python3 -m compileall src dags tests

dag-list:
	docker compose run --rm airflow-cli airflow dags list

scaffold-analyses:
	PYTHONPATH=$(PYTHONPATH) python3 -m airflow_template.analyses.scaffold $(CODES)

scaffold-from-configs:
	PYTHONPATH=$(PYTHONPATH) python3 -m airflow_template.analyses.scaffold --from-configs
