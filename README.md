# Asset Management Data Pipeline - Documentacao da POC

## 1. Arquitetura e Fluxo de Dados

O ecossistema para essa POC é baseado em processamento distribuido com Apache Spark operando de forma isolada e em conteineres para mitigar gargalos de dependencias locais. O fluxo realiza a extracao via JDBC Driver de forma sincrona a partir do banco relacional PostgreSQL, envia os DataFrames para o modulo PortfolioTransformer (onde sao aplicados os Inner Joins de integridade e regras de negocio) e exporta a Tabela Flat unificada salvando em formato fisico CSV no diretorio parametrizado pelo usuario.

## 2. Estrutura do Projeto
```
.
├── app/
│   ├── database_manager.py        # Inicialização de esquemas, seeds e extração JDBC
│   ├── main.py                    # Ponto de entrada do Spark (Captura argumentos de CLI com argparse)
│   └── transformations.py         # Core de regras de negócio, joins analíticos e Projeções
├── tests/
│   └── test_transformations.py    # Testes unitários com mocks de DataFrames Spark
├── docker-compose.yml             # Manifesto de infraestrutura (Spark App + Postgres DB)
├── run_poc.sh                     # Esteira automatizada e idempotente para Unix (Mac/Linux)
└── run_poc.bat                    # Esteira automatizada nativa para Windows (CMD)

```
## 3. Infraestrutura e Arquitetura Baseada em Containers

A infraestrutura desta POC foi projetada utilizando o **Docker Compose (`docker-compose.yml`)** para isolar, orquestrar e conectar os componentes da aplicação de forma totalmente agnóstica ao sistema operacional hospedeiro. O ambiente é composto por dois serviços principais que operam em uma rede virtual isolada:

* **Serviço `postgres` (Banco Transacional Relacional):** Atua como a nossa fonte de dados transacional (*Source DB*), simulando o banco de produção.
* **Serviço `spark-app` (Processamento Distribuído):** É o motor de computação analítica do nosso pipeline. O ponto crucial desta configuração é que a pasta local `./output` do seu computador está espelhada para o diretório interno `/output` do container, garantindo que os resultados gerados pelo Spark fiquem imediatamente disponíveis na sua máquina física.

Para a execucao local do ambiente, certifique-se de possuir o Docker Desktop instalado e ativo.


## 4. Como Executar e Validar Resultados

O pipeline aceita a parametrização do nome do diretório final de saída diretamente via argumento de terminal. O sistema injeta essa subpasta de forma automatizada e segura dentro do volume compartilhado.

### Inicialização do Pipeline

Em ambientes Unix (Mac/Linux):
```bash
chmod +x run_poc.sh
./run_poc.sh carteira_flat
```

Em ambientes Windows (Prompt de Comando/CMD):
```
run_poc.bat carteira_flat
```

As esteiras eliminam volumes antigos, inicializam os containers, injetam o codigo fonte local, baixam o driver JDBC do Postgres, executam o spark-submit repassando os parametros de CLI, rodam a suite de testes unitarios com Pytest calculando cobertura e encerram a infraestrutura de forma limpa. O resultado estara disponivel na pasta host local ./output/carteira_flat/ no formato part-00000-*.csv delimitado por ponto e virgula (;).

Nota: Caso nenhum argumento seja informado, o pipeline adota automaticamente "carteira_flat" como nome da subpasta padrão.

Validação do Resultado
As esteiras gerenciam todo o ciclo de vida dos containers, executam o processamento do Spark, rodam os testes unitários e salvam o arquivo analítico final na sua máquina host em:
```
./output/carteira_flat/ (ou no nome da subpasta que você informou no terminal).
```
## 5. Estrategia de Testes Unitarios e Regras de Negocio

O processo de teste utiliza Pytest integrado ao PySpark criando sessoes isoladas em memoria a partir de dados mocados:

- Integridade dos Joins Estruturais: Filtra posicoes orfas sem correspondencia de fundo ou ativo via Inner Joins.
- Resiliencia a Dados Opcionais: Garante estabilidade via Left Joins caso emissores ou precos de mercado estejam ausentes em uma data especifica, evitando descarte indevido da linha.
- Imutabilidade e Tipagem: Garante que as projecoes e conversoes de tipos (datas como yyyy-MM-dd e metricas como float64) mantenham a precisao analitica.

## 6. Pontos de Melhoria e Evolucao Arquitetural

- Orquestracao com Apache Airflow e Notificacao de Falhas: Construir DAGs para paralelizar a ingestao e implementar o metodo on_failure_callback para disparar alertas automaticos via webhooks (Slack/Teams) contendo logs em tempo real caso ocorram quebras de SLA.

- Migracao para Estrutura de Camadas (Arquitetura Medalhao): Separar o fluxo de dados estritamente em camadas Bronze (Ingestao bruta em Parquet), Silver (Dados limpos e deduplicados) e Gold (Visoes analiticas agregadas por negocio).

- Escalabilidade com Databricks, Delta Lake e Object Storage (S3): Persistir as camadas fisicas em Object Storages padrao S3 (AWS S3, Cloudflare R2), adotar tabelas Delta para garantir transacoes ACID com suporte a Time Travel e migrar o Spark local para clusters auto-scaling gerenciados para otimizacao de FinOps.

Silvio Martins - 
Engenheiro de dados
