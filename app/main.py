import os
import sys
import logging
import argparse
from pyspark.sql import SparkSession
from database_manager import DatabaseManager
from transformations import PortfolioTransformer

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

def main():
    parser = argparse.ArgumentParser(description="Pipeline de ETL Sicooperative Portfolio")
    parser.add_argument(
        "--output_path",
        type=str,
        default="carteira_flat",
        help="Nome da subpasta para salvamento do CSV final."
    )
    args = parser.parse_args()
    
    # Tratamento para garantir que o subdiretório fique preso ao volume /output
    sub_dir = args.output_path
    if sub_dir.startswith("/"):
        sub_dir = sub_dir.lstrip("/")
        
    target_dir = os.path.join("/output", sub_dir)

    logger.info(f"Diretorio de destino consolidado dentro do container: {target_dir}")
    spark = None

    try:
        spark = SparkSession.builder \
            .appName("sicooperative-portfolio-etl") \
            .getOrCreate()

        jdbc_url = "jdbc:postgresql://postgres:5432/asset_management"
        conn_props = {
            "user": "admin",
            "password": "supersecretpassword",
            "driver": "org.postgresql.Driver"
        }

        db = DatabaseManager(jdbc_url, conn_props)
        
        logger.info("Executando checagem de tabelas e carga inicial de sementes...")
        db.initialize_schema_and_data()

        logger.info("Iniciando a extracao de dados do banco relacional...")
        positions_df = db.extract_table(spark, "posicao_carteira")
        funds_df = db.extract_table(spark, "fundo")
        assets_df = db.extract_table(spark, "ativo")
        issuers_df = db.extract_table(spark, "emissor")
        market_prices_df = db.extract_table(spark, "preco_mercado")

        logger.info("Aplicando regras de negocio e joins analiticos...")
        consolidated_portfolio_df = PortfolioTransformer.build_flat_view(
            positions_df, funds_df, assets_df, issuers_df, market_prices_df
        )

        # --- FORÇA EXIBIÇÃO EM CONSOLE (AÇÃO SÍNCRONA) ---
        total_rows = consolidated_portfolio_df.count()
        logger.info(f"=== [CHECK-POINT] Total de linhas calculadas: {total_rows} ===")
        
        if total_rows > 0:
            logger.info("Previa dos dados gerados nas transformacoes:")
            consolidated_portfolio_df.show(5, truncate=False)
        else:
            logger.warning("ALERTA CRITICO: O DataFrame final resultou em 0 linhas apos as transformacoes!")
        # -------------------------------------------------

        logger.info(f"Iniciando a gravacao do arquivo consolidado de carteiras em: {target_dir}")
        # Forçamos a escrita síncrona coletando em partição única
        consolidated_portfolio_df.coalesce(1).write \
            .mode("overwrite") \
            .option("header", "true") \
            .option("delimiter", ";") \
            .csv(target_dir)
            
        logger.info("Processo de ETL executado de ponta a ponta sem erros.")

    except Exception as err:
        logger.error(f"Falha critica durante a execucao do pipeline: {err}", exc_info=True)
        sys.exit(1)

    finally:
        if spark:
            logger.info("Encerrando a sessao activa do Spark...")
            spark.stop()

if __name__ == "__main__":
    main()