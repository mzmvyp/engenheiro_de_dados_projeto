"""
Binance WebSocket Producer → Kafka

Este script conecta na API pública de WebSocket da Binance,
recebe os trades em tempo real e envia para o Kafka.

=== Como funciona o WebSocket da Binance ===

A Binance oferece streams públicos (sem autenticação) para dados
de mercado. O stream `<symbol>@trade` envia cada trade executado.

Exemplo de mensagem recebida:
{
    "e": "trade",       # Tipo do evento
    "E": 1672531200000, # Timestamp do evento (epoch ms)
    "s": "BTCUSDT",     # Symbol (par de negociação)
    "t": 123456789,     # Trade ID
    "p": "23456.78",    # Preço
    "q": "0.001",       # Quantidade
    "T": 1672531200000, # Timestamp do trade
    "m": true,          # O comprador é o maker?
    "M": true           # Best price match?
}

=== Como funciona o Kafka Producer ===

Analogia com Java/JMS:
- No JMS, você cria um ConnectionFactory, Session e MessageProducer
- No Kafka, você cria um Producer com configurações similares

Analogia com Oracle:
- É como um processo que faz INSERT em uma tabela, mas a "tabela"
  é distribuída e outros processos podem ler em tempo real.

=== Por que usar `key` no Kafka? ===

Cada mensagem Kafka pode ter uma `key`. Mensagens com a mesma key
vão para a mesma partição. Usamos o symbol (ex: "BTCUSDT") como key
para garantir que trades do mesmo par fiquem na mesma partição e
em ordem cronológica.
"""

import json
import logging
import signal
import sys
import time
from datetime import datetime, timezone

import websocket
from confluent_kafka import Producer

from config import binance_config, kafka_config

# Configuração de logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("BinanceProducer")

# ============================================================
# Métricas simples (em produção, usaríamos Prometheus/Grafana)
# ============================================================
metrics = {
    "messages_sent": 0,
    "messages_failed": 0,
    "bytes_sent": 0,
    "start_time": None,
}


def create_kafka_producer() -> Producer:
    """
    Cria e configura o Kafka Producer.

    Analogia Java/Spring:
    É como configurar um JmsTemplate com ConnectionFactory.
    As configurações aqui são equivalentes ao application.properties
    do Spring Boot para Kafka.
    """
    config = {
        # Endereço do broker Kafka
        "bootstrap.servers": kafka_config.broker,
        # Identificador do producer (útil para debug/monitoramento)
        "client.id": "binance-websocket-producer",
        # Garante que o líder da partição confirmou a escrita
        # "all" = mais seguro (espera todas as réplicas), mas temos 1 broker
        # "1" = líder confirma, bom para nosso caso local
        "acks": "1",
        # Tempo máximo para agrupar mensagens (em ms)
        "linger.ms": kafka_config.linger_ms,
        # Tamanho máximo do batch de mensagens (em bytes)
        "batch.size": kafka_config.batch_size,
        # Compressão das mensagens
        "compression.type": kafka_config.compression_type,
        # Tentativas automáticas em caso de erro transitório
        "retries": 3,
        # Tempo entre retentativas (em ms)
        "retry.backoff.ms": 500,
    }

    logger.info(
        "Criando Kafka Producer: broker=%s, topic=%s",
        kafka_config.broker,
        kafka_config.topic_trades,
    )
    return Producer(config)


def delivery_callback(err, msg):
    """
    Callback chamado quando o Kafka confirma (ou falha) o envio.

    Analogia Oracle: é como o COMMIT/ROLLBACK após um INSERT.
    Se `err` é None, o dado foi gravado com sucesso.
    """
    if err is not None:
        metrics["messages_failed"] += 1
        logger.error("Falha ao enviar mensagem: %s", err)
    else:
        metrics["messages_sent"] += 1
        metrics["bytes_sent"] += len(msg.value())


def transform_trade(raw_trade: dict) -> dict:
    """
    Transforma o trade bruto da Binance em formato padronizado.

    Por que transformar aqui e não deixar tudo para o Spark?
    Fazemos apenas uma normalização leve (renomear campos, converter tipos).
    O Spark fará a limpeza pesada depois (dedup, validação, etc).

    É como o "pre-processing" em uma sessão do PowerCenter:
    captura bruta com transformações mínimas.
    """
    # Timestamp de quando recebemos o dado (para calcular latência)
    ingestion_ts = datetime.now(timezone.utc).isoformat()

    return {
        # Metadados da ingestão
        "ingestion_timestamp": ingestion_ts,
        "source": "binance_websocket",
        # Dados do trade (nomes descritivos em vez de letras)
        "event_type": raw_trade.get("e", "trade"),
        "event_time": raw_trade.get("E"),  # epoch ms
        "symbol": raw_trade.get("s", "").upper(),
        "trade_id": raw_trade.get("t"),
        "price": raw_trade.get("p"),  # string → Spark converte para decimal
        "quantity": raw_trade.get("q"),  # string → idem
        "trade_time": raw_trade.get("T"),  # epoch ms
        "is_buyer_maker": raw_trade.get("m", False),
        # Dados brutos preservados (para debug/reprocessamento)
        "raw_data": json.dumps(raw_trade),
    }


class BinanceWebSocketProducer:
    """
    Classe principal que gerencia a conexão WebSocket e o envio ao Kafka.

    Ciclo de vida:
    1. Conecta no WebSocket da Binance (múltiplos streams)
    2. Para cada trade recebido, transforma e envia ao Kafka
    3. Em caso de desconexão, reconecta automaticamente
    4. Encerra gracefully com SIGINT/SIGTERM (Ctrl+C)
    """

    def __init__(self):
        self.producer = create_kafka_producer()
        self.ws = None
        self.running = True

        # Registra signal handlers para shutdown graceful
        # Analogia: é como o SHUTDOWN IMMEDIATE do Oracle — para de aceitar
        # novas conexões e finaliza as transações em andamento.
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _signal_handler(self, signum, frame):
        """Handler para sinais de parada (Ctrl+C ou docker stop)."""
        logger.info("Sinal %d recebido. Encerrando gracefully...", signum)
        self.running = False
        if self.ws:
            self.ws.close()

    def _build_ws_url(self) -> str:
        """
        Constrói a URL do WebSocket combinando múltiplos streams.

        A Binance permite combinar até 1024 streams em uma única conexão.
        URL format: wss://stream.binance.com:9443/ws/<stream1>/<stream2>/...
        """
        streams = [f"{symbol}@trade" for symbol in binance_config.symbols]
        url = f"{binance_config.ws_base_url}/{'/'.join(streams)}"
        logger.info("WebSocket URL: %s", url)
        return url

    def _on_message(self, ws, message: str):
        """
        Callback chamado para cada mensagem recebida do WebSocket.

        Analogia PowerCenter:
        - WebSocket = Source Qualifier (lê os dados)
        - transform_trade = Expression Transformation (transforma)
        - producer.produce = Target (escreve no destino)
        """
        try:
            raw_trade = json.loads(message)

            # Ignora mensagens que não são trades (ex: heartbeats)
            if raw_trade.get("e") != "trade":
                return

            # Transforma o trade para formato padronizado
            trade = transform_trade(raw_trade)
            trade_json = json.dumps(trade)

            # Envia para o Kafka
            # key = symbol (garante ordem por par de cripto na partição)
            self.producer.produce(
                topic=kafka_config.topic_trades,
                key=trade["symbol"].encode("utf-8"),
                value=trade_json.encode("utf-8"),
                callback=delivery_callback,
            )

            # poll(0) processa callbacks pendentes sem bloquear
            # Analogia: é como o dbms_output.put_line — precisa "flushar"
            self.producer.poll(0)

        except json.JSONDecodeError:
            logger.warning("Mensagem inválida (não é JSON): %s", message[:100])
        except Exception as e:
            logger.error("Erro ao processar trade: %s", e, exc_info=True)

    def _on_error(self, ws, error):
        """Callback para erros do WebSocket."""
        logger.error("Erro no WebSocket: %s", error)

    def _on_close(self, ws, close_status_code, close_msg):
        """Callback quando o WebSocket fecha."""
        logger.warning(
            "WebSocket fechado: code=%s, msg=%s", close_status_code, close_msg
        )

    def _on_open(self, ws):
        """Callback quando o WebSocket conecta com sucesso."""
        logger.info(
            "WebSocket conectado! Monitorando: %s",
            ", ".join(s.upper() for s in binance_config.symbols),
        )
        metrics["start_time"] = time.time()

    def _log_metrics(self):
        """Loga métricas de performance a cada intervalo."""
        if metrics["start_time"] is None:
            return
        elapsed = time.time() - metrics["start_time"]
        rate = metrics["messages_sent"] / elapsed if elapsed > 0 else 0
        logger.info(
            "Métricas — Enviados: %d | Falhas: %d | Bytes: %.1f KB | Taxa: %.1f msg/s | Uptime: %.0fs",
            metrics["messages_sent"],
            metrics["messages_failed"],
            metrics["bytes_sent"] / 1024,
            rate,
            elapsed,
        )

    def run(self):
        """
        Loop principal com reconexão automática.

        Se a conexão cair, espera um tempo crescente antes de reconectar
        (exponential backoff). Isso evita sobrecarregar o servidor da Binance.

        Analogia: é como o PMON do Oracle que reinicia processos que caem.
        """
        reconnect_delay = 1  # segundos (começa em 1, dobra até 60)
        max_reconnect_delay = 60

        logger.info("=" * 60)
        logger.info("CryptoDataLake — Binance WebSocket Producer")
        logger.info("Symbols: %s", binance_config.symbols)
        logger.info("Kafka broker: %s", kafka_config.broker)
        logger.info("Kafka topic: %s", kafka_config.topic_trades)
        logger.info("=" * 60)

        while self.running:
            try:
                url = self._build_ws_url()

                self.ws = websocket.WebSocketApp(
                    url,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                    on_open=self._on_open,
                )

                # run_forever bloqueia até a conexão fechar
                # ping_interval: envia ping a cada 30s para manter a conexão viva
                self.ws.run_forever(ping_interval=30, ping_timeout=10)

                if not self.running:
                    break

                # Se chegou aqui, a conexão caiu — reconectar
                logger.warning(
                    "Conexão perdida. Reconectando em %ds...", reconnect_delay
                )
                self._log_metrics()
                time.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, max_reconnect_delay)

            except Exception as e:
                logger.error("Erro fatal: %s", e, exc_info=True)
                if not self.running:
                    break
                time.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, max_reconnect_delay)

        # Shutdown graceful
        logger.info("Flushing mensagens pendentes no Kafka...")
        # flush() espera todas as mensagens serem entregues (timeout 10s)
        remaining = self.producer.flush(timeout=10)
        if remaining > 0:
            logger.warning("%d mensagens não foram entregues!", remaining)

        self._log_metrics()
        logger.info("Producer encerrado.")


if __name__ == "__main__":
    producer = BinanceWebSocketProducer()
    producer.run()
