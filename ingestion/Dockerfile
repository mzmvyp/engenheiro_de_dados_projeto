# ============================================================
# Dockerfile para o Producer (ingestão Binance → Kafka)
# ============================================================
# Imagem leve com Python 3.11. Usamos slim para economizar
# espaço e tempo de build.
#
# Analogia: é como preparar um servidor Linux dedicado para
# rodar apenas o processo de ingestão — mínimo necessário.
# ============================================================

FROM python:3.11-slim

# librdkafka é a lib C que o confluent-kafka (Python) usa por baixo.
# Sem ela, o pip install confluent-kafka falha.
RUN apt-get update && \
    apt-get install -y --no-install-recommends gcc librdkafka-dev && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copia e instala dependências primeiro (cache de camadas Docker)
# Se as dependências não mudarem, o Docker reutiliza o cache.
COPY ingestion/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copia o código da ingestão
COPY ingestion/ .

# Executa o producer WebSocket por padrão
CMD ["python", "binance_producer.py"]
