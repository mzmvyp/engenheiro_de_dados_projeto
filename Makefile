# ============================================================
# CryptoDataLake — Makefile
# ============================================================
# Centraliza todos os comandos do projeto em targets simples.
#
# Uso:
#   make setup     → Prepara o ambiente (copia .env, sobe infra)
#   make run       → Inicia tudo (infra + producer + streaming)
#   make stop      → Para todos os containers
#   make status    → Mostra status dos containers
#   make logs      → Mostra logs em tempo real
#   make test      → Roda testes unitários
#   make clean     → Remove containers, volumes e dados
#
# Analogia: é como o Control-M com jobs pré-definidos.
# Em vez de lembrar 10 comandos docker, roda um "make <target>".
# ============================================================

.PHONY: setup run stop status logs test clean help \
        infra-up infra-down producer-start producer-stop \
        streaming-start streaming-stop kafka-topics backfill

# Variáveis
COMPOSE = docker compose
COMPOSE_STREAMING = $(COMPOSE) --profile streaming
COMPOSE_INGESTION = $(COMPOSE) --profile ingestion
COMPOSE_ALL = $(COMPOSE) --profile streaming --profile ingestion

# ============================================================
# TARGETS PRINCIPAIS
# ============================================================

## help: Mostra esta ajuda
help:
	@echo ""
	@echo "╔══════════════════════════════════════════════════╗"
	@echo "║         CryptoDataLake — Comandos Make          ║"
	@echo "╠══════════════════════════════════════════════════╣"
	@echo "║                                                  ║"
	@echo "║  SETUP & RUN                                     ║"
	@echo "║  make setup       Prepara o ambiente             ║"
	@echo "║  make run         Inicia tudo (infra+dados)      ║"
	@echo "║  make stop        Para todos os containers       ║"
	@echo "║  make restart     Reinicia tudo                  ║"
	@echo "║                                                  ║"
	@echo "║  INFRAESTRUTURA                                  ║"
	@echo "║  make infra-up    Sobe Kafka, MinIO, Spark       ║"
	@echo "║  make infra-down  Derruba infraestrutura         ║"
	@echo "║  make status      Status dos containers          ║"
	@echo "║  make logs        Logs em tempo real             ║"
	@echo "║                                                  ║"
	@echo "║  DADOS                                           ║"
	@echo "║  make producer-start  Inicia producer Binance    ║"
	@echo "║  make producer-stop   Para o producer            ║"
	@echo "║  make streaming-start Inicia Spark Streaming     ║"
	@echo "║  make streaming-stop  Para Spark Streaming       ║"
	@echo "║  make backfill        Backfill 7 dias histórico  ║"
	@echo "║  make kafka-topics    Lista tópicos do Kafka     ║"
	@echo "║                                                  ║"
	@echo "║  DESENVOLVIMENTO                                 ║"
	@echo "║  make test        Roda testes unitários          ║"
	@echo "║  make lint        Verifica estilo do código      ║"
	@echo "║  make clean       Remove tudo (containers+dados) ║"
	@echo "║                                                  ║"
	@echo "╚══════════════════════════════════════════════════╝"
	@echo ""

## setup: Prepara o ambiente para primeira execução
setup:
	@echo "=== CryptoDataLake — Setup ==="
	@if [ ! -f .env ]; then \
		cp .env.example .env; \
		echo "✔ .env criado a partir de .env.example"; \
	else \
		echo "✔ .env já existe"; \
	fi
	@echo "=== Construindo imagens Docker ==="
	$(COMPOSE_ALL) build
	@echo "=== Subindo infraestrutura base ==="
	$(COMPOSE) up -d zookeeper kafka minio spark-master spark-worker
	@echo "=== Aguardando serviços ficarem healthy ==="
	@sleep 15
	@echo "=== Inicializando tópicos Kafka e bucket MinIO ==="
	$(COMPOSE) up kafka-init minio-init
	@echo ""
	@echo "=== Setup completo! ==="
	@echo "Kafka UI:     http://localhost:9093 (broker externo)"
	@echo "MinIO Console: http://localhost:9001 (minioadmin/minioadmin123)"
	@echo "Spark Master:  http://localhost:8080"
	@echo ""
	@echo "Próximos passos:"
	@echo "  make producer-start   → Inicia coleta de dados da Binance"
	@echo "  make streaming-start  → Inicia pipeline Kafka→Delta Lake"
	@echo "  make run              → Inicia tudo de uma vez"

## run: Inicia tudo — infraestrutura + producer + streaming
run: infra-up
	@echo "=== Aguardando infraestrutura estabilizar ==="
	@sleep 10
	@echo "=== Inicializando Kafka e MinIO ==="
	$(COMPOSE) up kafka-init minio-init
	@sleep 5
	@echo "=== Iniciando Producer (Binance → Kafka) ==="
	$(COMPOSE_INGESTION) up -d producer
	@echo "=== Iniciando Spark Streaming (Kafka → Delta Lake) ==="
	$(COMPOSE_STREAMING) up -d spark-submit
	@echo ""
	@echo "=== CryptoDataLake rodando! ==="
	@echo "Use 'make status' para verificar os containers"
	@echo "Use 'make logs' para acompanhar os logs"

## stop: Para todos os containers (sem remover dados)
stop:
	@echo "=== Parando todos os containers ==="
	$(COMPOSE_ALL) stop
	@echo "=== Containers parados ==="

## restart: Reinicia tudo
restart: stop run

# ============================================================
# INFRAESTRUTURA
# ============================================================

## infra-up: Sobe apenas a infraestrutura (Kafka, MinIO, Spark)
infra-up:
	@echo "=== Subindo infraestrutura ==="
	$(COMPOSE) up -d zookeeper kafka minio spark-master spark-worker
	@echo "=== Infraestrutura iniciada ==="

## infra-down: Derruba infraestrutura (mantém volumes)
infra-down:
	@echo "=== Derrubando infraestrutura ==="
	$(COMPOSE_ALL) down
	@echo "=== Infraestrutura derrubada ==="

## status: Mostra status de todos os containers
status:
	@echo "=== Status dos containers ==="
	$(COMPOSE_ALL) ps -a

## logs: Mostra logs em tempo real (Ctrl+C para sair)
logs:
	$(COMPOSE_ALL) logs -f --tail=50

# ============================================================
# COMPONENTES INDIVIDUAIS
# ============================================================

## producer-start: Inicia o producer Binance → Kafka
producer-start:
	@echo "=== Iniciando Producer ==="
	$(COMPOSE_INGESTION) up -d producer
	@echo "Producer iniciado. Logs: make logs-producer"

## producer-stop: Para o producer
producer-stop:
	@echo "=== Parando Producer ==="
	$(COMPOSE_INGESTION) stop producer

## streaming-start: Inicia o Spark Streaming (Kafka → Delta Bronze)
streaming-start:
	@echo "=== Iniciando Spark Streaming ==="
	$(COMPOSE_STREAMING) up -d spark-submit
	@echo "Streaming iniciado. Logs: make logs-streaming"

## streaming-stop: Para o Spark Streaming
streaming-stop:
	@echo "=== Parando Spark Streaming ==="
	$(COMPOSE_STREAMING) stop spark-submit

## kafka-topics: Lista os tópicos do Kafka
kafka-topics:
	@echo "=== Tópicos Kafka ==="
	docker exec cryptodl-kafka kafka-topics --list --bootstrap-server localhost:9092

## backfill: Carrega dados históricos (últimos 7 dias) via REST API
backfill:
	@echo "=== Iniciando backfill de dados históricos ==="
	$(COMPOSE_INGESTION) run --rm producer python binance_rest_producer.py --days 7 --interval 1m
	@echo "=== Backfill completo ==="

# Logs por componente
logs-producer:
	docker logs -f cryptodl-producer --tail=50

logs-streaming:
	docker logs -f cryptodl-spark-submit --tail=50

logs-kafka:
	docker logs -f cryptodl-kafka --tail=50

# ============================================================
# DESENVOLVIMENTO & TESTES
# ============================================================

## test: Roda testes unitários com pytest
test:
	@echo "=== Rodando testes ==="
	python -m pytest tests/ -v --tb=short
	@echo "=== Testes concluídos ==="

## lint: Verifica estilo do código com ruff
lint:
	@echo "=== Verificando estilo do código ==="
	python -m ruff check ingestion/ spark/ tests/
	@echo "=== Lint concluído ==="

## lint-fix: Corrige problemas de estilo automaticamente
lint-fix:
	python -m ruff check --fix ingestion/ spark/ tests/

# ============================================================
# LIMPEZA
# ============================================================

## clean: Remove todos os containers, imagens e volumes
clean:
	@echo "=== ATENÇÃO: Isso remove TODOS os dados! ==="
	@echo "Pressione Ctrl+C em 5 segundos para cancelar..."
	@sleep 5
	$(COMPOSE_ALL) down -v --rmi local --remove-orphans
	@echo "=== Limpeza completa ==="
