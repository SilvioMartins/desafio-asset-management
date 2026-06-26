import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, date_format
from pyspark.sql.utils import AnalysisException

logger = logging.getLogger(__name__)

class PortfolioTransformer:
    def __init__(self):
        pass

    @staticmethod
    def build_flat_view(positions: DataFrame, funds: DataFrame, assets: DataFrame, 
                        issuers: DataFrame, market_prices: DataFrame) -> DataFrame:
        try:
            # Joins estruturais base da carteira
            enriched_portfolio = positions.join(funds, "id_fundo", "inner") \
                                          .join(assets, "id_ativo", "inner")
            
            # Acoplamento das informações do emissor
            enriched_portfolio = enriched_portfolio.join(issuers, "id_emissor", "left")
            
            # Join composto (chave + data de referencia) para acoplamento do preco de fechamento historico
            enriched_portfolio = enriched_portfolio.join(
                market_prices, 
                (enriched_portfolio["id_ativo"] == market_prices["id_ativo"]) & 
                (enriched_portfolio["data_posicao"] == market_prices["data_referencia"]), 
                "left"
            )
            
            # Projeção e higienização do Schema final para a tabela Flat (Camada Golden)
            flat_view = enriched_portfolio.select(
                date_format(col("data_posicao"), "yyyy-MM-dd").alias("data_posicao"),
                col("cnpj_fundo").cast("string"),
                col("nome_fundo").cast("string"),
                col("tipo_fundo").cast("string"),
                col("codigo_ativo").cast("string"),
                col("nome_ativo").cast("string"),
                col("classe_ativo").cast("string"),
                col("indexador").cast("string"),
                date_format(col("data_vencimento"), "yyyy-MM-dd").alias("data_vencimento"),
                col("nome_emissor").cast("string"),
                col("cnpj_emissor").cast("string"),
                col("setor").alias("setor_emissor").cast("string"),
                col("rating").alias("rating_emissor").cast("string"),
                col("quantidade").cast("string"),
                col("preco_unitario").cast("string"),
                col("preco_market").alias("preco_mercado").cast("string"),
                col("valor_financeiro").cast("string"),
                col("percentual_pl").cast("string"),
                col("fonte_preco").cast("string")
            )
            return flat_view

        except AnalysisException as ae:
            logger.error(f"Incompatibilidade detectada no schema ou nas chaves de join: {ae}")
            raise ae
        except Exception as e:
            logger.error(f"Erro inesperado no processamento analitico das carteiras: {e}")
            raise e