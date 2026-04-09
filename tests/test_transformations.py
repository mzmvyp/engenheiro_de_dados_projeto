"""
Testes para as transformações Spark (Semana 1: schema validation).

Nesta semana, testamos apenas que o schema está correto e
que os tipos são os esperados. Na Semana 2, adicionaremos
testes para os batch jobs Bronze→Silver→Gold.
"""

import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "spark"))


class TestTradeSchema:
    """Testes para o schema dos trades na camada Bronze."""

    def test_schema_import(self):
        """Verifica que o schema pode ser importado sem erro."""
        from streaming_job import TRADE_SCHEMA

        assert TRADE_SCHEMA is not None

    def test_schema_has_required_fields(self):
        """Verifica que o schema tem todos os campos necessários."""
        from streaming_job import TRADE_SCHEMA

        field_names = [f.name for f in TRADE_SCHEMA.fields]

        required = [
            "ingestion_timestamp",
            "source",
            "event_type",
            "event_time",
            "symbol",
            "trade_id",
            "price",
            "quantity",
            "trade_time",
            "is_buyer_maker",
            "raw_data",
        ]

        for field in required:
            assert field in field_names, f"Campo '{field}' faltando no schema"

    def test_schema_field_types(self):
        """Verifica os tipos dos campos no schema."""
        from streaming_job import TRADE_SCHEMA
        from pyspark.sql.types import StringType, LongType, BooleanType

        field_types = {f.name: type(f.dataType) for f in TRADE_SCHEMA.fields}

        assert field_types["symbol"] == StringType
        assert field_types["trade_id"] == LongType
        assert field_types["price"] == StringType  # Convertido em Silver
        assert field_types["is_buyer_maker"] == BooleanType
        assert field_types["event_time"] == LongType

    def test_schema_field_count(self):
        """Verifica que o schema tem o número esperado de campos."""
        from streaming_job import TRADE_SCHEMA

        # 11 campos base + 7 campos extras do REST (klines) = 18
        assert len(TRADE_SCHEMA.fields) == 18
