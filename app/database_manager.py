import sys
import logging
from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException

logger = logging.getLogger(__name__)

class DatabaseManager:
    def __init__(self, jdbc_url: str, properties: dict):
        self.jdbc_url = jdbc_url
        self.properties = properties

    def initialize_schema_and_data(self):
        try:
            import psycopg2
            
            conn = psycopg2.connect(
                host="postgres",
                database="asset_management",
                user=self.properties["user"],
                password=self.properties["password"],
                connect_timeout=5
            )
            cursor = conn.cursor()
            
            # DDL de criacao do modelo relacional mapeado
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS EMISSOR (
                    id_emissor SERIAL PRIMARY KEY,
                    nome_emissor VARCHAR(200) NOT NULL,
                    cnpj_emissor VARCHAR(14) NOT NULL UNIQUE,
                    setor VARCHAR(100),
                    rating VARCHAR(10)
                );
                
                CREATE TABLE IF NOT EXISTS ATIVO (
                    id_ativo SERIAL PRIMARY KEY,
                    codigo_ativo VARCHAR(50) NOT NULL UNIQUE,
                    nome_ativo VARCHAR(150) NOT NULL,
                    classe_ativo VARCHAR(50) NOT NULL,
                    indexador VARCHAR(20),
                    data_vencimento DATE,
                    id_emissor INT REFERENCES EMISSOR(id_emissor)
                );

                CREATE TABLE IF NOT EXISTS FUNDO (
                    id_fundo SERIAL PRIMARY KEY,
                    cnpj_fundo VARCHAR(14) NOT NULL UNIQUE,
                    nome_fundo VARCHAR(150) NOT NULL,
                    tipo_fundo VARCHAR(50),
                    data_inicio DATE,
                    status VARCHAR(20)
                );

                CREATE TABLE IF NOT EXISTS POSICAO_CARTEIRA (
                    id_posicao SERIAL PRIMARY KEY,
                    data_posicao DATE NOT NULL,
                    id_fundo INT REFERENCES FUNDO(id_fundo),
                    id_ativo INT REFERENCES ATIVO(id_ativo),
                    quantidade DECIMAL(18,4) NOT NULL,
                    preco_unitario DECIMAL(18,4) NOT NULL,
                    valor_financeiro DECIMAL(18,2) NOT NULL,
                    percentual_pl DECIMAL(5,2) NOT NULL
                );

                CREATE TABLE IF NOT EXISTS PRECO_MERCADO (
                    id_preco SERIAL PRIMARY KEY,
                    data_referencia DATE NOT NULL,
                    id_ativo INT REFERENCES ATIVO(id_ativo),
                    preco_market DECIMAL(18,4) NOT NULL,
                    fonte_preco VARCHAR(50)
                );
            """)

            cursor.execute("SELECT COUNT(*) FROM EMISSOR;")
            if cursor.fetchone()[0] == 0:
                # Carga de mock realista com tickers e dados imperfeitos do mercado financeiro
                cursor.execute("""
                    INSERT INTO EMISSOR (nome_emissor, cnpj_emissor, setor, rating) VALUES
                    ('BANCO BRADESCO S.A.', '60746948000112', 'Financeiro', 'AAA'),
                    ('VALE S.A.', '33592510000154', 'Mineracao', 'AA+');

                    INSERT INTO ATIVO (codigo_ativo, nome_ativo, classe_ativo, indexador, data_vencimento, id_emissor) VALUES
                    ('BRBBDCCDB471', 'CDB BRADESCO', 'Renda Fixa', 'CDI', '2028-12-15', 1),
                    ('VALE3', 'ACAO VALE ON', 'Renda Variavel', 'PRE', NULL, 2);

                    INSERT INTO FUNDO (cnpj_fundo, nome_fundo, tipo_fundo, data_inicio, status) VALUES
                    ('42345987000100', 'SICOOP COOPERATIVO FI RENDA FIXA', 'Renda Fixa', '2022-03-10', 'ATIVO');

                    INSERT INTO POSICAO_CARTEIRA (data_posicao, id_fundo, id_ativo, quantidade, preco_unitario, valor_financeiro, percentual_pl) VALUES
                    ('2026-06-24', 1, 1, 1452.8741, 105.5342, 153327.91, 62.45),
                    ('2026-06-24', 1, 2, 850.0000, 68.4200, 58157.00, 23.68);

                    INSERT INTO PRECO_MERCADO (data_referencia, id_ativo, preco_market, fonte_preco) VALUES
                    ('2026-06-24', 1, 105.5410, 'ANBIMA'),
                    ('2026-06-24', 2, 68.4500, 'B3');
                """)
            
            conn.commit()
            cursor.close()
            conn.close()
            
        except psycopg2.OperationalError as db_err:
            logger.error(f"Erro de conectividade com a instancia do Postgres: {db_err}")
            sys.exit(1)
        except Exception as e:
            logger.error(f"Falha inesperada na preparacao do schema semente: {e}")
            sys.exit(1)

    def extract_table(self, spark: SparkSession, table_name: str):
        try:
            return spark.read.jdbc(self.jdbc_url, table_name, properties=self.properties)
        except AnalysisException as analysis_err:
            logger.error(f"Objeto '{table_name}' nao localizado no catalogo JDBC: {analysis_err}")
            raise analysis_err
        except Exception as e:
            logger.error(f"Erro ao ler lote de dados da tabela '{table_name}': {e}")
            raise e