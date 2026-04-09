"""
Binance REST API Producer → Kafka (backfill de dados históricos)

Este script é o complemento do binance_producer.py (WebSocket).
Enquanto o WebSocket captura dados em tempo real, este script
busca dados históricos via REST API para preencher períodos
em que o streaming estava desligado.

=== Quando usar? ===
1. Ao configurar o projeto pela primeira vez (backfill inicial)
2. Após uma queda do streaming (preencher o gap)
3. Para testes com dados reais sem precisar esperar o streaming

=== API Binance /klines ===
O endpoint /api/v3/klines retorna dados OHLCV (candlesticks):
- Open, High, Low, Close, Volume
- Disponível em intervalos: 1m, 5m, 15m, 1h, 4h, 1d, etc.
- Máximo de 1000 candles por request
- Rate limit: 1200 requests/min (com 6000 weight units/min)
- Sem necessidade de API key para dados públicos

Analogia PowerCenter:
- Este script é como um "Full Load" ou "Initial Load"
- O WebSocket producer é como um "CDC" (Change Data Capture)
"""

import argparse
import json
import logging
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import Producer

from config import binance_config, kafka_config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("BinanceRESTProducer")


def create_kafka_producer() -> Producer:
    """Cria o Kafka Producer (mesma configuração do WebSocket producer)."""
    config = {
        "bootstrap.servers": kafka_config.broker,
        "client.id": "binance-rest-producer",
        "acks": "1",
        "linger.ms": kafka_config.linger_ms,
        "batch.size": kafka_config.batch_size,
        "compression.type": kafka_config.compression_type,
    }
    return Producer(config)


def fetch_klines(
    symbol: str,
    interval: str = "1m",
    start_time: int = None,
    end_time: int = None,
    limit: int = 1000,
) -> list:
    """
    Busca dados OHLCV (candlesticks) da API REST da Binance.

    Retorna uma lista de candles, cada um com:
    [open_time, open, high, low, close, volume, close_time,
     quote_volume, trades_count, taker_buy_base_vol,
     taker_buy_quote_vol, ignore]

    Analogia Oracle:
    É como um SELECT na tabela de candles com filtro por período:
    SELECT * FROM klines WHERE symbol = :symbol
    AND open_time BETWEEN :start AND :end
    ORDER BY open_time LIMIT :limit
    """
    url = f"{binance_config.rest_base_url}/klines"
    params = {
        "symbol": symbol.upper(),
        "interval": interval,
        "limit": limit,
    }

    if start_time:
        params["startTime"] = start_time
    if end_time:
        params["endTime"] = end_time

    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()

    return response.json()


def kline_to_trade_format(kline: list, symbol: str) -> dict:
    """
    Converte um candle (kline) para formato similar ao trade.

    Na camada Bronze, queremos um formato consistente. Cada candle
    gera um registro com os dados OHLCV, que o Spark usará para
    criar as camadas Silver e Gold.
    """
    ingestion_ts = datetime.now(timezone.utc).isoformat()

    return {
        "ingestion_timestamp": ingestion_ts,
        "source": "binance_rest_klines",
        "event_type": "kline",
        "event_time": kline[0],  # open_time (epoch ms)
        "symbol": symbol.upper(),
        "trade_id": None,  # Klines não têm trade_id individual
        "price": kline[4],  # close price
        "quantity": kline[5],  # volume
        "trade_time": kline[6],  # close_time (epoch ms)
        "is_buyer_maker": None,
        # Dados específicos do kline
        "open": kline[1],
        "high": kline[2],
        "low": kline[3],
        "close": kline[4],
        "volume": kline[5],
        "quote_volume": kline[7],
        "trades_count": kline[8],
        "raw_data": json.dumps(kline),
    }


def backfill_symbol(
    producer: Producer,
    symbol: str,
    interval: str,
    start_time: int,
    end_time: int,
):
    """
    Faz o backfill de um symbol, buscando dados em lotes de 1000.

    Como a API retorna no máximo 1000 candles por request,
    iteramos avançando o start_time a cada lote.

    Analogia PL/SQL: é como um cursor que percorre blocos de registros
    com FETCH BULK COLLECT LIMIT 1000.
    """
    total_sent = 0
    current_start = start_time

    logger.info(
        "Backfill %s: interval=%s, de %s até %s",
        symbol.upper(),
        interval,
        datetime.fromtimestamp(start_time / 1000, tz=timezone.utc).isoformat(),
        datetime.fromtimestamp(end_time / 1000, tz=timezone.utc).isoformat(),
    )

    while current_start < end_time:
        try:
            klines = fetch_klines(
                symbol=symbol,
                interval=interval,
                start_time=current_start,
                end_time=end_time,
                limit=1000,
            )

            if not klines:
                logger.info("Sem mais dados para %s a partir de %d", symbol, current_start)
                break

            for kline in klines:
                trade = kline_to_trade_format(kline, symbol)
                trade_json = json.dumps(trade)

                producer.produce(
                    topic=kafka_config.topic_trades,
                    key=symbol.upper().encode("utf-8"),
                    value=trade_json.encode("utf-8"),
                )

            # Avança o start_time para o close_time do último candle + 1ms
            current_start = klines[-1][6] + 1
            total_sent += len(klines)

            # Flush periódico para não acumular muitas mensagens em memória
            producer.flush(timeout=5)

            logger.info(
                "%s: %d candles enviados (total: %d)",
                symbol.upper(),
                len(klines),
                total_sent,
            )

            # Rate limiting: respeitar limites da Binance
            # 1200 req/min = 20 req/s → esperar 100ms entre requests
            time.sleep(0.1)

            # Se recebeu menos que o limit, não há mais dados
            if len(klines) < 1000:
                break

        except requests.exceptions.HTTPError as e:
            if e.response.status_code == 429:
                # Rate limited — esperar antes de tentar novamente
                logger.warning("Rate limited pela Binance. Aguardando 60s...")
                time.sleep(60)
            else:
                logger.error("Erro HTTP ao buscar %s: %s", symbol, e)
                raise
        except Exception as e:
            logger.error("Erro ao processar %s: %s", symbol, e, exc_info=True)
            raise

    logger.info("Backfill %s completo: %d candles enviados", symbol.upper(), total_sent)
    return total_sent


def main():
    """
    Ponto de entrada do script de backfill.

    Uso:
        python binance_rest_producer.py --days 7 --interval 1m
        python binance_rest_producer.py --days 30 --interval 1h
    """
    parser = argparse.ArgumentParser(
        description="Backfill de dados históricos da Binance para o Kafka"
    )
    parser.add_argument(
        "--days",
        type=int,
        default=7,
        help="Quantidade de dias para buscar (default: 7)",
    )
    parser.add_argument(
        "--interval",
        type=str,
        default="1m",
        choices=["1m", "5m", "15m", "1h", "4h", "1d"],
        help="Intervalo dos candles (default: 1m)",
    )
    parser.add_argument(
        "--symbols",
        type=str,
        default=None,
        help="Symbols separados por vírgula (default: usa config)",
    )

    args = parser.parse_args()

    # Calcula período
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - (args.days * 24 * 60 * 60 * 1000)

    symbols = (
        args.symbols.lower().split(",") if args.symbols else binance_config.symbols
    )

    logger.info("=" * 60)
    logger.info("CryptoDataLake — Binance REST Backfill Producer")
    logger.info("Symbols: %s", symbols)
    logger.info("Intervalo: %s", args.interval)
    logger.info("Período: últimos %d dias", args.days)
    logger.info("=" * 60)

    producer = create_kafka_producer()
    grand_total = 0

    for symbol in symbols:
        total = backfill_symbol(
            producer=producer,
            symbol=symbol,
            interval=args.interval,
            start_time=start_ms,
            end_time=now_ms,
        )
        grand_total += total

    # Flush final
    remaining = producer.flush(timeout=30)
    if remaining > 0:
        logger.warning("%d mensagens não foram entregues!", remaining)

    logger.info("=" * 60)
    logger.info("Backfill completo! Total: %d candles enviados", grand_total)
    logger.info("=" * 60)


if __name__ == "__main__":
    main()
