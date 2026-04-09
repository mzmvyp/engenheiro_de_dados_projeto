"""
Spark Structured Streaming: Kafka → Delta Lake (Bronze)

Este é o job de streaming que consome os trades do Kafka e persiste
no Delta Lake na camada Bronze. Roda continuamente (24/7).

=== O que é Spark Structured Streaming? ===

Imagine que você tem uma tabela no Oracle e, a cada INSERT feito por
outro processo, seu SELECT atualiza automaticamente. É isso que o
Structured Streaming faz:

- Trata o stream de dados como uma "tabela infinita" que cresce
- Você escreve queries como se fosse batch, mas executam em micro-batches
- Cada micro-batch processa os novos dados que chegaram desde o último

=== O que é Delta Lake? ===

Delta Lake é uma camada sobre o Parquet que adiciona:
- Transações ACID (como Oracle!) — reads nunca veem dados parciais
- Schema enforcement — rejeita dados que não batem com o schema
- Time travel — consegue consultar dados de versões anteriores
- MERGE/UPDATE/DELETE — operações que Parquet puro não suporta

Analogia Oracle: Delta Lake é como uma tabela IOT (Index-Organized Table)
com flashback e constraints — dados organizados, versionados e protegidos.

=== Por que Bronze? ===

Na arquitetura Medallion:
- Bronze = dados brutos (como área de staging do PowerCenter)
- Silver = dados limpos e tipados (como tabela final após ETL)
- Gold = dados agregados para consumo (como views materializadas)

Neste job, escrevemos na Bronze sem transformação — apenas ingestão.
"""

import os
import logging

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    current_timestamp,
    to_date,
    year,
    month,
    dayofmonth,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    BooleanType,
)

# ============================================================
# Configuração via variáveis de ambiente
# ============================================================
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9093")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_TRADES", "crypto.trades.raw")
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
DELTA_BRONZE_PATH = os.getenv("DELTA_BRONZE_PATH", "s3a://datalake/bronze/trades/")
CHECKPOINT_DIR = os.getenv(
    "SPARK_CHECKPOINT_DIR", "s3a://datalake/checkpoints/streaming/"
)

# Configuração de logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("StreamingJob")

# ============================================================
# Schema dos dados vindos do Kafka
# ============================================================
# Definimos o schema esperado do JSON que o producer envia.
# Analogia Oracle: é como um CREATE TABLE com os tipos das colunas.
# O Spark usa isso para parsear o JSON eficientemente.
#
# Por que definir explicitamente em vez de inferir?
# - Performance: inferir schema requer ler todo o JSON antes de processar
# - Segurança: garante que dados mal formatados são rejeitados
# - Documentação: deixa claro o formato esperado
TRADE_SCHEMA = StructType(
    [
        StructField("ingestion_timestamp", StringType(), True),
        StructField("source", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("event_time", LongType(), True),
        StructField("symbol", StringType(), True),
        StructField("trade_id", LongType(), True),
        StructField("price", StringType(), True),  # String → será convertido em Silver
        StructField("quantity", StringType(), True),  # Idem
        StructField("trade_time", LongType(), True),
        StructField("is_buyer_maker", BooleanType(), True),
        StructField("raw_data", StringType(), True),
        # Campos extras do REST producer (klines)
        StructField("open", StringType(), True),
        StructField("high", StringType(), True),
        StructField("low", StringType(), True),
        StructField("close", StringType(), True),
        StructField("volume", StringType(), True),
        StructField("quote_volume", StringType(), True),
        StructField("trades_count", LongType(), True),
    ]
)


def create_spark_session() -> SparkSession:
    """
    Cria e configura a SparkSession.

    A SparkSession é o ponto de entrada para qualquer operação Spark.
    Analogia Oracle: é como abrir uma conexão (sqlplus / ) com todas
    as configurações de NLS, optimizer hints, etc.

    As configurações de S3/MinIO são análogas ao TNS: dizem ao Spark
    ONDE e COMO conectar no storage.
    """
    logger.info("Criando SparkSession...")

    spark = (
        SparkSession.builder
        .appName("CryptoDataLake-StreamingBronze")
        # ---- Extensão Delta Lake ----
        # Habilita o suporte a tabelas Delta no Spark SQL
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension",
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # ---- Conexão com MinIO (S3-compatible) ----
        # endpoint: onde o MinIO está rodando
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        # credenciais de acesso
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        # path.style.access: necessário para MinIO (S3 padrão usa virtual-hosted)
        # MinIO: http://minio:9000/bucket/key (path-style)
        # AWS S3: http://bucket.s3.amazonaws.com/key (virtual-hosted)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem",
        )
        # Desabilita verificação de SSL (MinIO local não usa HTTPS)
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        # ---- Configurações de performance ----
        # Shuffle partitions: para streaming com pouco volume, 4 é suficiente
        # Default é 200 (para clusters grandes). Em 16GB RAM, 4 economiza memória.
        .config("spark.sql.shuffle.partitions", "4")
        # Adaptive Query Execution: otimiza o plano de execução em runtime
        # Analogia: é como o Oracle Cost-Based Optimizer que ajusta o plano
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    # Define nível de log (WARN para reduzir verbosidade)
    spark.sparkContext.setLogLevel("WARN")

    logger.info("SparkSession criada com sucesso!")
    return spark


def start_streaming(spark: SparkSession):
    """
    Inicia o pipeline de streaming: Kafka → Delta Lake Bronze.

    O pipeline tem 3 fases:
    1. READ: lê do Kafka (readStream)
    2. TRANSFORM: parseia o JSON e adiciona colunas de partição
    3. WRITE: escreve no Delta Lake (writeStream)

    Analogia PowerCenter:
    1. Source Qualifier: readStream + from_json (extrai os dados)
    2. Expression: select + withColumn (transforma)
    3. Target: writeStream (carrega no destino)
    """

    logger.info("=" * 60)
    logger.info("Iniciando Streaming: Kafka → Delta Lake Bronze")
    logger.info("Kafka broker: %s", KAFKA_BROKER)
    logger.info("Kafka topic: %s", KAFKA_TOPIC)
    logger.info("Delta path: %s", DELTA_BRONZE_PATH)
    logger.info("Checkpoint: %s", CHECKPOINT_DIR)
    logger.info("=" * 60)

    # ========================================================
    # FASE 1: READ — Leitura do Kafka
    # ========================================================
    # readStream cria um DataFrame "infinito" que continuamente
    # recebe dados do Kafka.
    #
    # Cada mensagem Kafka tem: key, value, topic, partition, offset, timestamp
    # O campo `value` contém nosso JSON (como BLOB no Oracle).
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        # startingOffsets: de onde começar a ler
        # "earliest" = desde o início do tópico (como SELECT * sem WHERE)
        # "latest" = só dados novos (como uma trigger AFTER INSERT)
        .option("startingOffsets", "earliest")
        # failOnDataLoss: não falhar se dados foram deletados do Kafka
        .option("failOnDataLoss", "false")
        # maxOffsetsPerTrigger: quantos registros processar por micro-batch
        # Limita para evitar picos de memória. 10k é um bom início.
        .option("maxOffsetsPerTrigger", "10000")
        .load()
    )

    # ========================================================
    # FASE 2: TRANSFORM — Parse do JSON e enriquecimento
    # ========================================================
    # O Kafka entrega `value` como bytes. Precisamos:
    # 1. Converter para string
    # 2. Parsear o JSON usando o schema definido
    # 3. Adicionar colunas para particionamento (date, year, month, day)
    parsed_stream = (
        raw_stream
        # Converte o value de bytes para string UTF-8
        .select(
            col("key").cast("string").alias("kafka_key"),
            from_json(col("value").cast("string"), TRADE_SCHEMA).alias("data"),
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
        )
        # "Achata" o struct `data` — extrai cada campo para coluna individual
        # Analogia SQL: é como fazer SELECT data.* FROM ... (no Oracle: JSON_TABLE)
        .select(
            "kafka_key",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "data.*",
        )
        # Adiciona timestamp de processamento pelo Spark
        .withColumn("spark_processing_time", current_timestamp())
        # Colunas de particionamento no Delta Lake
        # Particionar por data permite queries eficientes:
        # "Quero todos os trades de ontem" → lê só a partição de ontem
        # Analogia Oracle: é como PARTITION BY RANGE (trade_date)
        .withColumn(
            "partition_date",
            to_date(col("kafka_timestamp")),
        )
    )

    # ========================================================
    # FASE 3: WRITE — Persistência no Delta Lake
    # ========================================================
    # writeStream é o sink que materializa os dados no storage.
    #
    # outputMode "append": só adiciona novos registros (não atualiza)
    # Analogia: INSERT sem UPDATE — correto para dados imutáveis (trades)
    #
    # trigger: define a frequência dos micro-batches
    # processingTime="30 seconds": a cada 30s, processa tudo que chegou
    # Em produção, pode ser "10 seconds" ou até "continuous" (experimental)
    query = (
        parsed_stream.writeStream
        # Formato Delta Lake (em vez de Parquet puro)
        .format("delta")
        # Append = só insere novos registros
        .outputMode("append")
        # Particionamento: por data (1 pasta por dia)
        # Estrutura: bronze/trades/partition_date=2024-01-15/part-00000.parquet
        .partitionBy("partition_date")
        # Checkpoint: diretório que guarda o progresso do streaming
        # Se o job reiniciar, ele continua de onde parou (exactly-once)
        # Analogia: é como o SCN (System Change Number) do Oracle —
        # marca até onde os dados foram processados
        .option("checkpointLocation", CHECKPOINT_DIR)
        # Trigger: frequência de processamento
        .trigger(processingTime="30 seconds")
        # Nome da query (visível na Spark UI)
        .queryName("kafka_to_delta_bronze")
        # Start: inicia o streaming (non-blocking, retorna query handle)
        .start(DELTA_BRONZE_PATH)
    )

    logger.info("Streaming iniciado! Query ID: %s", query.id)
    logger.info("Monitorando em http://localhost:4040")

    # awaitTermination: bloqueia o processo até o streaming ser parado
    # Similar a um loop infinito, mas gerenciado pelo Spark
    query.awaitTermination()


def main():
    """Ponto de entrada do job de streaming."""
    spark = None
    try:
        spark = create_spark_session()
        start_streaming(spark)
    except KeyboardInterrupt:
        logger.info("Job interrompido pelo usuário (Ctrl+C)")
    except Exception as e:
        logger.error("Erro fatal no streaming: %s", e, exc_info=True)
        raise
    finally:
        if spark:
            logger.info("Encerrando SparkSession...")
            spark.stop()
            logger.info("SparkSession encerrada.")


if __name__ == "__main__":
    main()
