# Change Data Capture (CDC) Pipeline: OLTP to Lakehouse Makefile

.PHONY: help build up down restart ps clean test dbt-compile run-streamer run-reconciler

help:
	@echo "CDC Pipeline Makefile commands:"
	@echo "  build             Build all custom Docker images"
	@echo "  up                Start all database, streaming, and lakehouse services"
	@echo "  down              Stop all docker services"
	@echo "  restart           Stop and start all services"
	@echo "  ps                View running services"
	@echo "  clean             Stop services and purge all persistent volumes/checkpoints"
	@echo "  test              Run pytest test suite"
	@echo "  dbt-compile       Compile dbt models"
	@echo "  run-streamer      Start Spark Structured Streaming Bronze consumer"
	@echo "  run-reconciler    Run data quality reconciliation audit"

build:
	docker-compose -f docker/docker-compose.yml build

up:
	docker-compose -f docker/docker-compose.yml up -d
	@echo "Waiting for services to become healthy..."
	sleep 15

down:
	docker-compose -f docker/docker-compose.yml down

restart: down up

ps:
	docker-compose -f docker/docker-compose.yml ps

clean:
	docker-compose -f docker/docker-compose.yml down -v
	rm -rf spark/spark-warehouse/
	rm -rf spark/checkpoints/
	rm -rf dbt/target/ dbt/dbt_packages/
	@echo "Volumes and metadata checkpoints purged."

test:
	pytest tests/ -v

dbt-compile:
	cd dbt && dbt deps && dbt compile --profiles-dir .

run-streamer:
	spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.0.0 spark/bronze_streamer.py

run-reconciler:
	python airflow/scripts/data_reconciler.py

# builds