"""
Configuração centralizada do módulo de ingestão.

Analogia Oracle: é como o init.ora/spfile — todos os parâmetros
de configuração ficam em um lugar só. Aqui usamos variáveis de
ambiente (do .env) com valores default para desenvolvimento local.

Por que usar variáveis de ambiente?
- É o padrão "12-Factor App" para configuração
- Permite mudar comportamento sem alterar código
- Facilita deploy em diferentes ambientes (dev, staging, prod)
"""

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class KafkaConfig:
    """Configurações do Kafka broker e producer."""

    broker: str = os.getenv("KAFKA_BROKER", "localhost:9093")
    topic_trades: str = os.getenv("KAFKA_TOPIC_TRADES", "crypto.trades.raw")

    # Configurações do producer (tunadas para baixa latência)
    # linger_ms: tempo máximo que o producer espera para agrupar mensagens
    # antes de enviar. 10ms é um bom equilíbrio entre latência e throughput.
    # Analogia: é como o batch size do SQL*Loader — agrupa registros antes
    # de fazer o INSERT.
    linger_ms: int = 10

    # batch_size: tamanho máximo do batch em bytes (16KB)
    batch_size: int = 16384

    # compression: comprime as mensagens antes de enviar
    # Reduz uso de rede e disco no Kafka. "gzip" tem boa taxa de compressão.
    compression_type: str = "gzip"


@dataclass(frozen=True)
class BinanceConfig:
    """Configurações da API Binance."""

    # Pares de cripto para monitorar
    symbols: list = None

    # URLs da API (dados públicos, sem necessidade de API key)
    ws_base_url: str = os.getenv(
        "BINANCE_WS_BASE_URL", "wss://stream.binance.com:9443/ws"
    )
    rest_base_url: str = os.getenv(
        "BINANCE_REST_BASE_URL", "https://api.binance.com/api/v3"
    )

    def __post_init__(self):
        # dataclass frozen não permite atribuição direta, usamos __dict__
        if self.symbols is None:
            symbols_str = os.getenv("BINANCE_SYMBOLS", "btcusdt,ethusdt,solusdt,bnbusdt")
            object.__setattr__(self, "symbols", symbols_str.lower().split(","))


# Instâncias globais (singleton pattern simples)
kafka_config = KafkaConfig()
binance_config = BinanceConfig()
