#!/bin/bash

TARGET_DIR=${1:-"/output/carteira_flat"}

if ! command -v docker &> /dev/null; then
    echo "Erro: Docker nao instalado ou inacessivel."
    exit 1
fi

if ! docker info &> /dev/null; then
    echo "Erro: Daemon do Docker nao esta rodando."
    exit 1
fi

if docker compose version &> /dev/null; then
    DOCKER_CMD="docker compose"
else
    DOCKER_CMD="docker-compose"
fi

$DOCKER_CMD down -v &> /dev/null
$DOCKER_CMD up -d

docker exec -u 0 asset_spark_app rm -rf /app /tests
docker exec -u 0 asset_spark_app mkdir -p /app /tests

docker cp ./app/. asset_spark_app:/app/
docker cp ./tests/. asset_spark_app:/tests/
docker exec -u 0 asset_spark_app chown -R root:root /app /tests

docker exec -u 0 asset_spark_app bash -c "
    if [ -f /app/ransformations.py ] && [ ! -f /app/transformations.py ]; then
        mv /app/ransformations.py /app/transformations.py
    fi

    pip install --no-cache-dir pytest pytest-cov psycopg2-binary pyspark findspark
    
    REQ_FILE=\$(find /app -iname 'requirements.txt' | head -n 1)
    if [ ! -z \"\$REQ_FILE\" ]; then
        pip install -r \"\$REQ_FILE\"
    fi
    
    curl -s -o /opt/spark/jars/postgresql-42.7.2.jar https://jdbc.postgresql.org/download/postgresql-42.7.2.jar
    
    /opt/spark/bin/spark-submit --jars /opt/spark/jars/postgresql-42.7.2.jar /app/main.py --output_path \"$TARGET_DIR\"
    
    export SPARK_HOME=/opt/spark
    export PYTHONPATH=\$SPARK_HOME/python:\$SPARK_HOME/python/lib/py4j-0.10.9.7-src.zip:\$PYTHONPATH
    python3 -m pytest --cov=/app/ --cov-report=term-missing /tests/
"

# Captura apenas o nome do subdiretório (padrão: carteira_flat)
SUB_DIR=${1:-"carteira_flat"}
# Limpa possíveis barras digitadas por engano para não quebrar a concatenação
SUB_DIR=$(echo "$SUB_DIR" | sed 's/^\///')

# ... [validações do docker e comandos compose permanecem iguais] ...

    echo "Disparando o spark-submit via caminho absoluto com parametro de saida..."
    /opt/spark/bin/spark-submit --jars /opt/spark/jars/postgresql-42.7.2.jar /app/main.py --output_path "$SUB_DIR"
    
# ... [bloco do pytest permanece igual] ...

echo "=== [3/5] Listando o diretorio de resultados gerados ==="
# Como está preso ao volume local ./output, mapeamos direto a subpasta no host
LOCAL_OUTPUT_DIR="./output/$SUB_DIR"

echo "Conteudo de '$LOCAL_OUTPUT_DIR':"
ls -la "$LOCAL_OUTPUT_DIR" 2>/dev/null || echo "Diretorio de output nao localizado localmente."


CSV_FILE=$(find "$LOCAL_OUTPUT_DIR" -name "*.csv" | head -n 1 2>/dev/null)
if [ -f "$CSV_FILE" ]; then
    echo "Arquivo localizado: $CSV_FILE"
    head -n 5 "$CSV_FILE"
else
    echo "Nenhum arquivo CSV localizado no diretorio alvo."
fi

$DOCKER_CMD down -v