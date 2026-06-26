import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, DateType
from datetime import datetime, date
from app.transformations import PortfolioTransformer

@pytest.fixture(scope="session")
def spark_session():
    """Cria uma sessão Spark local compartilhada entre os testes."""
    spark = SparkSession.builder \
        .master("local[*]") \
        .appName("pyspark-unit-testing") \
        .getOrCreate()
    yield spark
    spark.stop()

def test_build_flat_view_structure_and_joins(spark_session):
    # 1. Definição de Schemas para criar DataFrames mockados com tipos reais
    schema_fundo = StructType([
        StructField("id_fundo", IntegerType(), False),
        StructField("cnpj_fundo", StringType(), False),
        StructField("nome_fundo", StringType(), False),
        StructField("tipo_fundo", StringType(), False)
    ])
    
    schema_ativo = StructType([
        StructField("id_ativo", IntegerType(), False),
        StructField("codigo_ativo", StringType(), False),
        StructField("nome_ativo", StringType(), False),
        StructField("classe_ativo", StringType(), False),
        StructField("indexador", StringType(), True),
        StructField("data_vencimento", DateType(), True),
        StructField("id_emissor", IntegerType(), True)
    ])

    schema_posicao = StructType([
        StructField("id_posicao", IntegerType(), False),
        StructField("data_posicao", DateType(), False),
        StructField("id_fundo", IntegerType(), False),
        StructField("id_ativo", IntegerType(), False),
        StructField("quantidade", DoubleType(), False),
        StructField("preco_unitario", DoubleType(), False),
        StructField("valor_financeiro", DoubleType(), False),
        StructField("percentual_pl", DoubleType(), False)
    ])

    schema_emissor = StructType([
        StructField("id_emissor", IntegerType(), False),
        StructField("nome_emissor", StringType(), False),
        StructField("cnpj_emissor", StringType(), False),
        StructField("setor", StringType(), True),
        StructField("rating", StringType(), True)
    ])

    schema_preco = StructType([
        StructField("id_preco", IntegerType(), False),
        StructField("data_referencia", DateType(), False),
        StructField("id_ativo", IntegerType(), False),
        StructField("preco_market", DoubleType(), False),
        StructField("fonte_preco", StringType(), False)
    ])

    # 2. Dados de Entrada Controlados (Mock)
    df_fundo = spark_session.createDataFrame([(1, "11111111000111", "SiCoop FI", "Renda Fixa")], schema_fundo)
    df_emissor = spark_session.createDataFrame([(10, "Banco Alfa", "12345678000199", "Financeiro", "AAA")], schema_emissor)
    
    df_ativo = spark_session.createDataFrame([
        (100, "ALFA_CDB", "CDB Alfa", "Renda Fixa", "CDI", date(2030, 1, 1), 10)
    ], schema_ativo)
    
    df_posicao = spark_session.createDataFrame([
        (1, date(2026, 6, 24), 1, 100, 10.0, 100.0, 1000.0, 10.0)
    ], schema_posicao)
    
    # Preço de mercado na mesma data da posição (deve cruzar com sucesso)
    df_preco = spark_session.createDataFrame([
        (50, date(2026, 6, 24), 100, 105.5, "B3")
    ], schema_preco)

    # 3. Execução do método de transformação analítica
    df_resultado = PortfolioTransformer.build_flat_view(
        df_posicao, df_fundo, df_ativo, df_emissor, df_preco
    )

    # 4. Validações (Asserts)
    
    # Validação 1: O resultado não pode ser vazio e deve conter exatamente 1 linha baseada no nosso mock
    assert df_resultado.count() == 1
    
    # Validação 2: Verificar se todas as colunas de saída foram convertidas estritamente para STRING (conforme o manual)
    for field in df_resultado.schema.fields:
        assert field.dataType == StringType(), f"A coluna {field.name} deveria ser do tipo StringType, mas é {field.dataType}"

    # Validação 3: Validar se o join temporal trouxe o preço de mercado correto correspondente à data
    row = df_resultado.collect()[0]
    assert row["preco_mercado"] == "105.5"
    assert row["fonte_preco"] == "B3"
    assert row["data_posicao"] == "2026-06-24"