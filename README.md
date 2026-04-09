# CryptoDataLake

[![CI Pipeline](https://github.com/mzmvyp/engenheiro_de_dados_projeto/actions/workflows/ci.yml/badge.svg)](https://github.com/mzmvyp/engenheiro_de_dados_projeto/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-orange?logo=apachespark)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-7.7-black?logo=apachekafka)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD8?logo=delta)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)

Pipeline de dados de criptomoedas **end-to-end** com arquitetura Medallion (Bronze → Silver → Gold), utilizando a stack moderna de Data Engineering.

## Arquitetura

```mermaid
graph LR
    A[Binance API] -->|WebSocket| B[Kafka Producer]
    B --> C[Apache Kafka]
    C -->|Structured Streaming| D[Spark]
    D --> E[Delta Lake Bronze]
    E -->|Batch Spark| F[Delta Lake Silver]
    F -->|dbt| G[Delta Lake Gold]
    G --> H[ML Pipeline - XGBoost]
    G --> I[Streamlit Dashboard]
    J[Apache Airflow] -->|Orquestra| D
    J -->|Orquestra| F
    J -->|Orquestra| G
    J -->|Orquestra| H
    K[Great Expectations] -->|Valida| E
    K -->|Valida| G
```

## Camadas do Data Lake

| Camada | Descrição | Formato | Partição |
|--------|-----------|---------|----------|
| **Bronze** | Dados brutos da Binance (trades) | Delta Lake (Parquet + log) | `partition_date` |
| **Silver** | Dados limpos, tipados e deduplicados | Delta Lake | `symbol`, `date` |
| **Gold** | Agregações OHLCV e indicadores técnicos | Delta Lake | `symbol`, `granularity` |

## Quick Start

### Pré-requisitos
- Docker e Docker Compose
- 16GB+ RAM (otimizado para ~6-7GB de containers)
- Python 3.11+ (para desenvolvimento local)

### Setup

```bash
# 1. Clone o repositório
git clone https://github.com/mzmvyp/engenheiro_de_dados_projeto.git
cd engenheiro_de_dados_projeto

# 2. Setup inicial (cria .env, builda imagens, sobe infra)
make setup

# 3. Inicia tudo (producer + streaming)
make run

# 4. Verificar status
make status
```

### URLs dos Serviços

| Serviço | URL | Credenciais |
|---------|-----|-------------|
| Spark Master UI | http://localhost:8080 | — |
| MinIO Console | http://localhost:9001 | minioadmin / minioadmin123 |
| Kafka (externo) | localhost:9093 | — |

## Comandos Úteis

```bash
make help              # Lista todos os comandos disponíveis
make status            # Status dos containers
make logs              # Logs em tempo real
make backfill          # Carrega 7 dias de dados históricos
make kafka-topics      # Lista tópicos do Kafka
make test              # Roda testes unitários
make lint              # Verifica estilo do código
make stop              # Para tudo
make clean             # Remove tudo (containers + dados)
```

## Tecnologias

| Tecnologia | Uso no Projeto |
|-----------|---------------|
| **Apache Kafka** | Message broker para ingestão em tempo real |
| **Apache Spark** | Processamento distribuído (streaming e batch) |
| **Delta Lake** | Storage layer com ACID transactions |
| **dbt** | Transformações SQL (Silver → Gold) |
| **Great Expectations** | Validação de qualidade dos dados |
| **Apache Airflow** | Orquestração do pipeline |
| **XGBoost** | Predição de preço (classificação) |
| **Streamlit** | Dashboard interativo |
| **Docker Compose** | Infraestrutura como código |
| **GitHub Actions** | CI/CD (lint, test, build) |

## Estrutura do Projeto

```
crypto-datalake/
├── ingestion/          # Kafka producers (WebSocket + REST)
├── spark/              # Spark jobs (streaming + batch)
├── dbt_project/        # Transformações SQL
├── quality/            # Great Expectations validations
├── ml/                 # ML pipeline (XGBoost)
├── airflow/            # DAGs de orquestração
├── dashboard/          # Streamlit app
├── tests/              # Testes unitários
├── docker-compose.yml  # Infraestrutura completa
└── Makefile            # Comandos centralizados
```

## Progresso

- [x] **Semana 1**: Docker Compose + Kafka + Spark Streaming + Delta Lake Bronze
- [ ] **Semana 2**: Transformações Spark (Bronze→Silver→Gold) + dbt
- [ ] **Semana 3**: Airflow + Great Expectations
- [ ] **Semana 4**: ML Pipeline + Dashboard + CI/CD + Documentação

## Autor

**Willian** — Engenheiro de Dados e ML | 15+ anos em sistemas críticos de telecom
