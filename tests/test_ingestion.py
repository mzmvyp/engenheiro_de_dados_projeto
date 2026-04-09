"""
Testes unitários para o módulo de ingestão.

Estes testes verificam a lógica de transformação e configuração
SEM precisar de Kafka ou Binance rodando.

Por que testar sem infraestrutura?
- Testes rápidos (rodam em < 1s)
- Podem rodar no CI/CD (GitHub Actions)
- Testam a LÓGICA, não a infraestrutura

Analogia: é como testar uma procedure PL/SQL com inputs
mockados, sem precisar dos dados reais na tabela.
"""

import json
import sys
import os

import pytest

# Adiciona o diretório de ingestão ao path para imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "ingestion"))

from config import KafkaConfig, BinanceConfig
from binance_producer import transform_trade


class TestConfig:
    """Testes para a configuração."""

    def test_kafka_config_defaults(self):
        """Verifica que os defaults da configuração Kafka estão corretos."""
        config = KafkaConfig()
        assert config.topic_trades == "crypto.trades.raw"
        assert config.linger_ms == 10
        assert config.batch_size == 16384
        assert config.compression_type == "gzip"

    def test_binance_config_defaults(self):
        """Verifica que os defaults da configuração Binance estão corretos."""
        config = BinanceConfig()
        assert "btcusdt" in config.symbols
        assert "ethusdt" in config.symbols
        assert len(config.symbols) == 4

    def test_binance_config_ws_url(self):
        """Verifica a URL base do WebSocket."""
        config = BinanceConfig()
        assert "stream.binance.com" in config.ws_base_url
        assert config.ws_base_url.startswith("wss://")


class TestTransformTrade:
    """Testes para a função transform_trade."""

    @pytest.fixture
    def sample_raw_trade(self):
        """
        Fixture que retorna um trade bruto da Binance.

        Fixtures no pytest são como "setup/teardown" do JUnit no Java,
        ou como um bloco de inicialização em PL/SQL (DECLARE ... BEGIN).
        """
        return {
            "e": "trade",
            "E": 1672531200000,
            "s": "BTCUSDT",
            "t": 123456789,
            "p": "23456.78",
            "q": "0.001",
            "T": 1672531200000,
            "m": True,
            "M": True,
        }

    def test_transform_basic_fields(self, sample_raw_trade):
        """Verifica que os campos são mapeados corretamente."""
        result = transform_trade(sample_raw_trade)

        assert result["symbol"] == "BTCUSDT"
        assert result["trade_id"] == 123456789
        assert result["price"] == "23456.78"
        assert result["quantity"] == "0.001"
        assert result["is_buyer_maker"] is True
        assert result["event_type"] == "trade"

    def test_transform_adds_metadata(self, sample_raw_trade):
        """Verifica que metadados de ingestão são adicionados."""
        result = transform_trade(sample_raw_trade)

        assert "ingestion_timestamp" in result
        assert result["source"] == "binance_websocket"

    def test_transform_preserves_raw_data(self, sample_raw_trade):
        """Verifica que os dados brutos são preservados para debug."""
        result = transform_trade(sample_raw_trade)

        assert "raw_data" in result
        raw_parsed = json.loads(result["raw_data"])
        assert raw_parsed["s"] == "BTCUSDT"

    def test_transform_output_is_json_serializable(self, sample_raw_trade):
        """Verifica que o output pode ser serializado para JSON (para envio ao Kafka)."""
        result = transform_trade(sample_raw_trade)
        json_str = json.dumps(result)
        assert isinstance(json_str, str)
        assert len(json_str) > 0

    def test_transform_handles_missing_fields(self):
        """Verifica que campos faltantes não causam erro."""
        incomplete_trade = {"e": "trade", "s": "ETHUSDT"}
        result = transform_trade(incomplete_trade)
        assert result["symbol"] == "ETHUSDT"
        assert result["trade_id"] is None
        assert result["price"] is None

    def test_transform_symbol_uppercase(self):
        """Verifica que o symbol é sempre uppercase."""
        trade = {"e": "trade", "s": "btcusdt", "t": 1}
        result = transform_trade(trade)
        assert result["symbol"] == "BTCUSDT"

    def test_transform_event_times_preserved(self, sample_raw_trade):
        """Verifica que os timestamps são preservados como epoch ms."""
        result = transform_trade(sample_raw_trade)
        assert result["event_time"] == 1672531200000
        assert result["trade_time"] == 1672531200000
