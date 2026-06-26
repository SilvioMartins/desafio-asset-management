@echo off
SETLOCAL EnableDelayedExpansion

set TARGET_DIR=%1
if "%TARGET_DIR%"=="" set TARGET_DIR=/output/carteira_flat

docker compose version >nul 2>&1
if %ERRORLEVEL% EQU 0 (
    set DOCKER_CMD=docker compose
) else (
    set DOCKER_CMD=docker-compose
)

!DOCKER_CMD! down -v
!DOCKER_CMD! up -d

docker exec -u 0 asset_spark_app rm -rf /app /tests
docker exec -u 0 asset_spark_app mkdir -p /app /tests

docker cp .\app\. asset_spark_app:/app/
docker cp .\tests\. asset_spark_app:/tests/
docker exec -u 0 asset_spark_app chown -R root:root /app /tests

docker exec -u 0 asset_spark_app pip install --no-cache-dir pytest pytest-cov psycopg2-binary pyspark findspark
docker exec -u 0 asset_spark_app curl -s -o /opt/spark/jars/postgresql-42.7.2.jar https://jdbc.postgresql.org/download/postgresql-42.7.2.jar

docker exec -u 0 asset_spark_app /opt/spark/bin/spark-submit --master local[*] --jars /opt/spark/jars/postgresql-42.7.2.jar /app/main.py --output_path "!TARGET_DIR!"

timeout /t 3 /nobreak >nul

docker exec -u 0 -e SPARK_HOME=/opt/spark -e PYTHONPATH=/opt/spark/python;/opt/spark/python/lib/py4j-0.10.9.7-src.zip asset_spark_app python3 -m pytest --cov=/app/ --cov-report=term-missing /tests/

@echo off
SETLOCAL EnableDelayedExpansion

set SUB_DIR=%1
if "%SUB_DIR%"=="" set SUB_DIR=carteira_flat
:: Remove barra normal ou invertida do início se o usuário digitar por engano
if "%SUB_DIR:~0,1%"=="/" set SUB_DIR=%SUB_DIR:~1%
if "%SUB_DIR:~0,1%"=="\" set SUB_DIR=%SUB_DIR:~1%

# ... [comandos docker compose e copia de arquivos permanecem iguais] ...

echo Disparando o spark-submit via parametro de velocidade...
docker exec -u 0 asset_spark_app /opt/spark/bin/spark-submit --master local[*] --jars /opt/spark/jars/postgresql-42.7.2.jar /app/main.py --output_path "!SUB_DIR!"

# ... [timeout e pytest permanecem iguais] ...

echo === [3/5] Listando o diretorio de resultados gerados ===
set LOCAL_OUTPUT_DIR=.\output\!SUB_DIR!

echo Conteudo de '!LOCAL_OUTPUT_DIR!':
if exist "!LOCAL_OUTPUT_DIR!" (
    dir "!LOCAL_OUTPUT_DIR!"
) else (
    echo Diretorio de output nao localizado localmente.
)

set CSV_FILE=
for /f "tokens=*" %%i in ('dir /b /s "!LOCAL_OUTPUT_DIR!\*.csv" 2^>nul') do (
    set CSV_FILE=%%i
    goto :FOUND_CSV
)

:FOUND_CSV
if defined CSV_FILE (
    echo Arquivo localizado: %CSV_FILE%
    powershell -Command "Get-Content '%CSV_FILE%' -TotalCount 5"
) else (
    echo Nenhum arquivo CSV localizado no diretorio alvo.
)

!DOCKER_CMD! down -v