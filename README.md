# Dott Lyon Medallion Data Pipeline

> Pipeline de Engenharia de Dados para ingestão, processamento, organização e disponibilização dos dados GBFS de bicicletas e patinetes Dott na Métropole de Lyon, utilizando arquitetura Medalhão e uma stack local, gratuita, reproduzível e orientada a estudo e portfólio.

## Status do projeto

[github.com/Gusta101/lyon-mobility-pipeline](https://github.com/Gusta101/lyon-mobility-pipeline)

![Status](<https://img.shields.io/badge/status-em andamento-blue>)
![Arquitetura](https://img.shields.io/badge/arquitetura-medallion-c9a227)
![Python](https://img.shields.io/badge/Python-3.14.10-3776AB)
![Spark](https://img.shields.io/badge/PySpark-processamento-E25A1C)
![Airflow](https://img.shields.io/badge/Airflow-orquestração-017CEE)
![Docker](https://img.shields.io/badge/Docker-ambiente-2496ED)

> O projeto está em planejamento. Comandos, produtos Gold e componentes descritos como planejados não devem ser interpretados como já implementados. Decisões ainda não definidas estão identificadas como **Not defined / TBD**.

## Sumário

- [1. Visão geral](#1-visão-geral)
- [2. Problema e motivação](#2-problema-e-motivação)
- [3. Fonte de dados](#3-fonte-de-dados)
- [4. Objetivos](#4-objetivos)
- [5. Estado final desejado](#5-estado-final-desejado)
- [6. Arquitetura proposta](#6-arquitetura-proposta)
- [7. Arquitetura Medalhão](#7-arquitetura-medalhão)
- [8. Stack tecnológica e decisões](#8-stack-tecnológica-e-decisões)
- [9. Estrutura do repositório](#9-estrutura-do-repositório)
- [10. Organização dos dados](#10-organização-dos-dados)
- [11. Fluxo da pipeline](#11-fluxo-da-pipeline)
- [12. Qualidade, auditoria e observabilidade](#12-qualidade-auditoria-e-observabilidade)
- [13. Segurança e configuração](#13-segurança-e-configuração)
- [14. Estratégia de testes](#14-estratégia-de-testes)
- [15. Execução local planejada](#15-execução-local-planejada)
- [16. Operação, idempotência e reprocessamento](#16-operação-idempotência-e-reprocessamento)
- [17. Roadmap local](#17-roadmap-local)
- [18. Critérios de sucesso](#18-critérios-de-sucesso)
- [19. Limitações conhecidas](#19-limitações-conhecidas)
- [20. Licença e uso dos dados](#20-licença-e-uso-dos-dados)
- [21. Autor](#21-autor)

## 1. Visão geral

Este projeto tem como objetivo construir uma pipeline de dados ponta a ponta usando dados de mobilidade compartilhada da Dott em Lyon. A solução deverá coletar snapshots do feed GBFS, preservar os dados recebidos, tratá-los, aplicar regras de qualidade, produzir conjuntos analíticos e disponibilizar uma camada de consumo por SQL.

A implementação será integralmente local e gratuita. O Data Lake será simulado com MinIO, os serviços serão executados em containers Docker e o Apache Airflow será responsável pela orquestração em Docker Compose. O DuckDB fornecerá a camada SQL local e as views estáveis de consumo sobre os arquivos Parquet publicados na Gold.

O projeto é intencionalmente orientado à documentação. Decisões arquiteturais, contratos de dados, regras de qualidade, mudanças de schema e procedimentos operacionais serão versionados junto ao código.

## 2. Problema e motivação

Feeds de mobilidade em tempo real representam o estado de um sistema em determinado instante. Consultar somente o estado atual não permite responder perguntas históricas, como:

- Como a disponibilidade de veículos varia por horário e dia da semana?
- Quais áreas concentram mais bicicletas ou patinetes disponíveis?
- Em quais momentos há maior indisponibilidade operacional?
- Como a distribuição espacial dos veículos muda ao longo do tempo?
- Há anomalias, quebras de schema ou períodos sem atualização do feed?

A pipeline será construída para transformar snapshots operacionais em dados históricos, governados e consultáveis. O foco não é apenas gerar um dashboard, mas demonstrar fundamentos de Engenharia de Dados: ingestão idempotente, armazenamento em camadas, transformação com PySpark, qualidade, rastreabilidade, orquestração, testes e infraestrutura reproduzível.

## 3. Fonte de dados

### Dataset escolhido

- **Nome:** Vélos et trottinettes Dott Lyon
- **Publicador:** Dott
- **Cobertura:** Métropole de Lyon, França
- **Formato:** GBFS em JSON
- **Versão informada pelo catálogo:** GBFS 2.3
- **Natureza:** dados em tempo real
- **Catálogo:** [Dott Lyon no transport.data.gouv.fr](https://transport.data.gouv.fr/datasets/tier-dott-gbfs-lyon)
- **Feed de descoberta GBFS:** [gbfs.json da Dott Lyon](https://gbfs.api.ridedott.com/public/v2/lyon/gbfs.json)
- **Termos de uso da API:** [Dott API Licence](https://ridedott.com/api-licence/)

O arquivo `gbfs.json` atua como feed de descoberta e fornece referências para os feeds disponibilizados pelo operador. A pipeline deverá descobrir os endpoints em tempo de execução, em vez de manter URLs internas fixas sempre que isso for possível.

### Estratégia de coleta

A fonte já disponibiliza uma API estruturada. Por isso, a primeira versão utilizará requisições HTTP com Python, e não Selenium. Automação de navegador seria mais lenta, mais frágil e desnecessária para esta origem. Um crawler ou Selenium poderá ser avaliado somente para uma segunda fonte que realmente dependa de navegação em página.

Cada execução deverá armazenar o payload original e metadados técnicos, possibilitando reconstruir o histórico a partir de snapshots sucessivos.

A frequência de coleta, os limites de requisição, os timeouts e a política exata de backoff permanecem **Not defined / TBD** e deverão ser definidos após revisão dos termos vigentes e testes controlados da origem.

### Atenção aos termos de uso

Antes da coleta recorrente ou da redistribuição de dados, devem ser revisados os termos vigentes da Dott. O catálogo informa licença não especificada e direciona o usuário aos termos da API. Este repositório não deverá publicar chaves, credenciais nem cópias redistribuíveis dos dados sem autorização.

## 4. Objetivos

### Objetivo principal

Desenvolver uma pipeline de dados completa, reproduzível e documentada, que transforme feeds GBFS da Dott Lyon em conjuntos históricos e analíticos organizados nas camadas Bronze, Silver e Gold.

### Objetivos técnicos

- Consumir e validar o feed de descoberta GBFS.
- Coletar snapshots dos feeds disponíveis em intervalos controlados.
- Preservar os payloads originais na camada Bronze.
- Padronizar schemas, tipos, timestamps e identificadores na Silver.
- Criar métricas e tabelas analíticas na Gold.
- Armazenar Bronze, Silver, Gold, Quarantine e Audit no MinIO.
- Usar Parquet nas camadas tratadas para leitura analítica eficiente.
- Orquestrar tarefas, dependências, tentativas, agendamentos e backfills com Airflow.
- Permitir reprocessamento por intervalo, feed, entidade e identificador de execução.
- Implementar logging, auditoria e testes de qualidade de dados.
- Disponibilizar views SQL locais com DuckDB.
- Permitir consumo por Power BI Desktop ou cliente SQL gratuito.
- Automatizar verificações de código, documentação e testes com GitHub Actions.
- Executar todo o projeto localmente com Docker Compose e sem dependência obrigatória de serviços pagos.

### Fora do escopo inicial

- Rastreamento de usuários ou viagens individuais.
- Previsão de demanda com Machine Learning.
- Streaming de baixa latência.
- Dashboard complexo antes da estabilização da pipeline.
- Infraestrutura distribuída ou serviços obrigatórios de nuvem.

## 5. Estado final desejado

### Ponto de partida

O projeto começa com:

- uma fonte pública/externa em JSON e padrão GBFS;
- ausência de histórico próprio;
- execução local e manual;
- nenhuma infraestrutura criada;
- foco em ferramentas gratuitas;
- documentação da arquitetura antes da implementação.

### Estado intermediário esperado

A primeira versão deverá possuir:

- MinIO simulando um Data Lake baseado em object storage;
- Bronze, Silver e Gold separadas logicamente;
- scripts Python e jobs PySpark independentes;
- dados Silver e Gold em Parquet;
- Quarantine e Audit persistidos no MinIO;
- DAGs no Airflow;
- banco local de metadados do Airflow;
- ambiente Docker Compose reproduzível;
- consultas SQL locais com DuckDB;
- testes automatizados;
- métricas de execução e qualidade;
- documentação de dados e operação.

### Estado final desejado

A arquitetura definitiva deverá permitir:

- preservar snapshots históricos no MinIO;
- reconstruir Silver e Gold a partir da Bronze;
- publicar produtos Gold somente após validação;
- disponibilizar views estáveis no DuckDB;
- conectar Power BI Desktop ou um cliente SQL às views locais;
- executar Airflow, MinIO, banco de metadados e componentes auxiliares com Docker Compose;
- executar CI pelo GitHub Actions;
- manter rastreabilidade entre fonte, objeto Bronze, transformação Silver, saída Gold e view de consumo;
- realizar backfill, replay e reprocessamento com parâmetros controlados;
- evoluir qualidade, observabilidade, retenção, recuperação e eficiência sem dependência obrigatória de nuvem.

O princípio de evolução será: **primeiro uma pipeline correta e observável; depois maturidade operacional, otimização e automação local**.

## 6. Arquitetura proposta

```mermaid
flowchart LR
    SRC["Dott Lyon<br/>GBFS 2.3"] -->|"gbfs.json / HTTP / JSON"| ING["Python<br/>discovery, coleta e metadata"]

    subgraph LOCAL["Docker Compose - ambiente local"]
        AF["Apache Airflow<br/>orquestração"]
        AFDB[("Airflow Metadata Database<br/>estado operacional")]
        SPARK["PySpark + Spark SQL<br/>processamento"]
        DDB["DuckDB<br/>query e serving"]
        VIEWS["Views SQL locais<br/>contrato de consumo"]

        subgraph MINIO["MinIO - object storage S3-compatible"]
            BR[("Bronze<br/>JSON original + metadata")]
            SI[("Silver<br/>Parquet validado")]
            GO[("Gold<br/>Parquet publicado")]
            QU[("Quarantine<br/>dados rejeitados")]
            AU[("Audit + Quality Metrics<br/>persistência local")]
        end
    end

    ING -->|"snapshots"| BR
    BR -->|"leitura Bronze"| SPARK
    SPARK -->|"publicação após Silver Gate"| SI
    SI -->|"leitura Silver"| SPARK
    SPARK -->|"publicação após Gold Gate"| GO
    GO -->|"consulta Parquet"| DDB
    DDB -->|"expõe"| VIEWS
    VIEWS -->|"SQL"| BI["Power BI Desktop<br/>ou SQL Client"]

    ING -->|"payload ou contrato inválido"| QU
    SPARK -->|"registros rejeitados"| QU

    ING -.->|"métricas e rastreabilidade"| AU
    SPARK -.->|"métricas e rastreabilidade"| AU
    DDB -.->|"status do refresh"| AU

    AF -.->|"scheduling, parâmetros, retries e backfill"| ING
    AF -.->|"dispara jobs"| SPARK
    AF -.->|"atualiza views após Gold válida"| DDB
    AF -.->|"persiste estado operacional"| AFDB

    GIT["Git + GitHub<br/>código e documentação"] -.->|"versionamento"| ING
    CI["GitHub Actions<br/>lint e testes"] -.->|"CI"| GIT

    LOCAL -.->|"executa serviços e mantém volumes"| AF
    LOCAL -.->|"executa serviços e mantém volumes"| MINIO

    LEG["Legenda: --> fluxo de dados ou consulta | -.-> controle, hosting, observabilidade, versionamento ou CI"]
```

O fluxo contínuo representa dados ou consultas. O fluxo tracejado representa controle, execução, observabilidade, infraestrutura, versionamento ou CI. Airflow não transporta dados, Docker Compose não processa dados e GitHub Actions não executa a pipeline operacional recorrente.

## 7. Arquitetura Medalhão

### Bronze: dados brutos e históricos

A Bronze preservará cada resposta recebida com o mínimo de alteração possível.

**Responsabilidades:**

- armazenar o JSON original;
- preservar o conteúdo recebido;
- registrar URL, feed, horário de coleta, status HTTP e identificador da execução;
- registrar content type, checksum, tamanho do payload e versão da pipeline;
- permitir auditoria, replay e reprocessamento;
- evitar sobrescrita de snapshots anteriores.

**Não deve fazer:**

- agregações;
- regras de negócio;
- renomeações destrutivas;
- remoção silenciosa de registros;
- correções do conteúdo original.

Payloads recebidos deverão ser preservados quando tecnicamente possível, inclusive quando falharem em validações de conteúdo. A política exata para respostas ilegíveis ou incompletas permanece **Not defined / TBD**.

### Silver: dados limpos e confiáveis

A Silver representará os dados padronizados em nível de entidade.

**Responsabilidades:**

- aplicar schema explícito;
- normalizar nomes de colunas;
- converter epoch para timestamps em UTC;
- registrar horário de ingestão e processamento;
- tratar duplicidades de forma documentada;
- validar campos obrigatórios;
- separar registros inválidos ou rejeitados;
- gravar arquivos Parquet particionados;
- manter granularidade adequada para análises históricas;
- preservar rastreabilidade até o objeto Bronze e o `run_id`.

### Gold: dados orientados ao negócio e consumo

A Gold conterá produtos de dados derivados da Silver.

**Produtos inicialmente candidatos:**

- disponibilidade de veículos por snapshot;
- disponibilidade por tipo de veículo;
- contagem por hora e dia da semana;
- distribuição por área geográfica, quando os campos permitirem;
- indicadores de atualização e qualidade do feed;
- dimensão de tempo;
- dimensão de veículo ou tipo de veículo, quando aplicável;
- fatos de disponibilidade e status operacional.

As tabelas definitivas serão determinadas após o profiling real dos feeds descobertos. DuckDB consumirá os arquivos Gold, mas não substituirá a camada Gold nem será o armazenamento oficial das camadas Medallion.

## 8. Stack tecnológica e decisões

### Python

Será a linguagem principal de integração. Ficará responsável por requisições HTTP, descoberta de feeds, validações iniciais, geração de metadados, interação com MinIO, tarefas auxiliares do Airflow e testes.

**Motivo da escolha:** ampla adoção em Engenharia de Dados, boa integração com APIs, Spark e Airflow, além de permitir reaproveitamento do conhecimento entre diferentes partes da pipeline.

### Requests ou cliente HTTP equivalente

Será utilizado para consumir os endpoints GBFS.

**Motivo da escolha:** a origem disponibiliza JSON via HTTP; portanto, uma chamada direta é mais simples e robusta que automação de navegador.

### PySpark

Será utilizado nas transformações Bronze → Silver e Silver → Gold.

**Motivo da escolha:** aproxima o projeto de cenários de processamento distribuído, oferece DataFrames e integração com Spark SQL e permite exercitar padrões relevantes de Engenharia de Dados.

O volume inicial pode não exigir processamento distribuído. PySpark é mantido por objetivo pedagógico e adiciona consumo de memória, tempo de inicialização, compatibilidade com Java e risco de gerar arquivos pequenos. Os containers e jobs deverão receber limites de recursos compatíveis com a máquina local.

### SQL e Spark SQL

Serão utilizados para regras declarativas, validações, agregações e construção de produtos Gold.

**Motivo da escolha:** SQL é essencial para modelagem, exploração e validação de dados e pode ser usado tanto no Spark SQL quanto na camada de consumo do DuckDB.

### Apache Airflow

Será responsável pela orquestração, e não pela lógica de negócio ou transporte de dados.

**Uso planejado:**

- agendar coletas;
- controlar dependências;
- executar retries com backoff;
- registrar logs operacionais;
- parametrizar intervalos;
- disparar jobs Python e PySpark;
- impedir avanço quando validações críticas falharem;
- permitir backfill e reprocessamento;
- atualizar views locais após publicação Gold válida;
- publicar métricas de auditoria.

Airflow adiciona complexidade operacional e exige banco de metadados, configuração e containers próprios. Seu uso é mantido para demonstrar scheduling, dependências, retries, backfill, parâmetros e observabilidade. O executor, o banco de metadados e o método exato de disparo dos jobs PySpark permanecem **Not defined / TBD**.

### MinIO

Será o armazenamento físico local das camadas Bronze, Silver, Gold, Quarantine e Audit. O MinIO é compatível com a API S3 e permite exercitar buckets, objetos, prefixos, credenciais, políticas de acesso e organização de um Data Lake baseado em object storage.

**Motivo da escolha:** permite estudar conceitos gerais de armazenamento de objetos e Data Lake sem custos obrigatórios de nuvem.

MinIO não deve ser tratado como reprodução integral de recursos específicos de uma plataforma de nuvem. Ele atende ao escopo local do projeto e não é uma solução temporária aguardando migração obrigatória.

### Parquet

Será o formato predominante da Silver e Gold.

**Motivo da escolha:** formato colunar apropriado para análise, compressão e leitura seletiva por engines como Spark e DuckDB.

### DuckDB

Será a engine SQL local responsável por consultar arquivos Parquet publicados na Gold e disponibilizar views SQL estáveis.

**Motivo da escolha:** possui baixa complexidade operacional, consulta Parquet de forma eficiente e separa os arquivos físicos do contrato SQL consumido por ferramentas analíticas.

O método exato de acesso do DuckDB aos objetos no MinIO, a persistência do arquivo de catálogo e a estratégia de atualização das views permanecem **Not defined / TBD**.

### Docker e Docker Compose

Executarão MinIO, Airflow, o banco de metadados e os componentes auxiliares necessários ao ambiente local.

**Motivo da escolha:** tornam o ambiente reproduzível, isolam dependências e reduzem diferenças entre máquinas. Docker Compose é suficiente para um ambiente educacional, local e single-host sem requisito de alta disponibilidade.

### Git e GitHub

Serão usados para versionamento, revisão, rastreamento de mudanças, documentação, issues e gestão do roadmap.

### GitHub Actions

Executará lint, testes unitários, testes de contrato, testes de qualidade, integrações viáveis e validações básicas de documentação em pushes e pull requests. Não será responsável pela execução recorrente da pipeline operacional.

### Power BI Desktop ou cliente SQL

Power BI Desktop poderá ser utilizado como consumidor opcional. O projeto também deverá permitir o uso de um cliente SQL gratuito, evitando que Power BI seja uma dependência obrigatória.

### Selenium

Não será utilizado na primeira versão.

**Motivo:** já existe uma API estruturada. Selenium só será introduzido se uma futura origem depender de interação com navegador e não oferecer alternativa apropriada.

## 9. Estrutura do repositório

```text
dott-lyon-medallion-pipeline/
├── .github/
│   ├── ISSUE_TEMPLATE/
│   └── workflows/
│       └── ci.yml
├── config/
│   ├── dev.example.yml
│   └── logging.yml
├── dags/
│   └── dott_lyon_medallion_dag.py
├── docs/
│   ├── architecture.md
│   ├── data-contracts.md
│   ├── data-dictionary.md
│   ├── operations.md
│   └── roadmap.md
├── infrastructure/
│   ├── airflow/
│   │   └── Dockerfile
│   ├── docker/
│   │   └── docker-compose.yml
│   ├── duckdb/
│   └── minio/
│       └── init-buckets.sh
├── medallion/
│   ├── bronze/
│   │   ├── data/
│   │   │   └── .gitkeep
│   │   ├── jobs/
│   │   │   └── ingest_gbfs.py
│   │   └── README.md
│   ├── silver/
│   │   ├── data/
│   │   │   └── .gitkeep
│   │   ├── jobs/
│   │   │   └── transform_gbfs.py
│   │   └── README.md
│   └── gold/
│       ├── data/
│       │   └── .gitkeep
│       ├── jobs/
│       │   └── build_marts.py
│       ├── sql/
│       │   └── views.sql
│       └── README.md
├── notebooks/
│   └── exploration/
├── src/
│   └── dott_pipeline/
│       ├── clients/
│       ├── common/
│       ├── quality/
│       └── storage/
├── tests/
│   ├── contract/
│   ├── data_quality/
│   ├── integration/
│   └── unit/
├── .env.example
├── .gitignore
├── CHANGELOG.md
├── CONTRIBUTING.md
├── LICENSE
├── Makefile
├── README.md
├── pyproject.toml
└── requirements.txt
```

### Princípios da estrutura

- `medallion/` torna explícitas as responsabilidades de Bronze, Silver e Gold.
- Cada camada possui jobs, documentação e uma referência local de `data/`.
- Os dados reais não serão versionados. As pastas `data/` existirão apenas para amostras pequenas autorizadas ou referência de desenvolvimento e serão protegidas pelo `.gitignore`.
- Os dados oficiais da pipeline residirão no MinIO.
- `src/dott_pipeline/` conterá código reutilizável, evitando duplicação entre jobs.
- `dags/` conterá apenas orquestração e chamadas aos módulos, não transformações extensas.
- `notebooks/` será exclusivo para exploração, nunca a implementação oficial da pipeline.
- `infrastructure/duckdb/` poderá conter scripts de inicialização das views e configuração local, sem armazenar dados Gold.

## 10. Organização dos dados

### Organização lógica no Data Lake

```text
datalake/
├── bronze/
│   └── dott_lyon/
│       └── <feed_name>/
│           └── ingestion_date=YYYY-MM-DD/
│               └── run_id=<id>/
│                   ├── payload.json
│                   └── metadata.json
├── silver/
│   └── dott_lyon/
│       └── <entity>/
│           └── event_date=YYYY-MM-DD/
│               └── part-*.parquet
├── gold/
│   └── dott_lyon/
│       └── <data_product>/
│           └── reference_date=YYYY-MM-DD/
│               └── part-*.parquet
├── quarantine/
│   └── dott_lyon/
│       └── <entity>/
│           └── processing_date=YYYY-MM-DD/
└── audit/
    └── <estrutura Not defined / TBD>
```

Bronze, Silver, Gold, Quarantine e Audit serão persistidos no MinIO. A estrutura exata de Audit, sua granularidade e seus formatos permanecem **Not defined / TBD**. Uma estrutura por pipeline, data de execução e `run_id` poderá ser avaliada, mas ainda não constitui requisito fechado.

### Metadados mínimos de ingestão

- `run_id`
- `source_system`
- `source_url`
- `feed_name`
- `requested_at_utc`
- `received_at_utc`
- `http_status`
- `content_type`
- `checksum`
- `payload_size_bytes`
- `record_count`, quando calculável
- `pipeline_version`

### Particionamento

O particionamento será definido com base em medições, não apenas por convenção. A primeira proposta usa data de ingestão na Bronze e data de referência nas camadas tratadas. Partições e arquivos excessivamente pequenos deverão ser evitados.

### Versionamento de schema

Schemas esperados devem ser documentados em `docs/data-contracts.md`. Mudanças incompatíveis devem:

- falhar uma validação controlada;
- enviar dados à Quarantine quando apropriado;
- gerar log, auditoria e alerta local quando configurado;
- ser documentadas antes da adaptação do pipeline.

### Persistência dos serviços

Volumes Docker deverão preservar, no mínimo:

- objetos do MinIO;
- banco de metadados do Airflow;
- logs necessários para operação;
- arquivo DuckDB, caso seja adotada persistência local do catálogo.

Nomes dos volumes, retenção, backup, limpeza e recuperação permanecem **Not defined / TBD**. A remoção de volumes deverá ser tratada como operação destrutiva.

Datasets candidatos Silver e Gold são estados lógicos da validação. Sua persistência física temporária não está definida e não deve ser presumida.

## 11. Fluxo da pipeline

```text
start
  └── discover_feeds
        └── extract_feed_snapshots
              └── validate_http_responses
                    └── write_bronze
                          └── validate_bronze
                                └── bronze_to_silver
                                      └── validate_silver
                                            └── silver_to_gold
                                                  └── validate_gold
                                                        └── refresh_local_views
                                                              └── publish_audit_metrics
                                                                    └── end
```

O Airflow controla dependências e estados, mas os dados não trafegam através do Airflow. A ingestão Python, os jobs PySpark, o MinIO e o DuckDB compõem o data plane.

A atualização das views deverá ocorrer apenas após a publicação de uma Gold válida. Uma falha crítica não deverá substituir a última versão estável disponível para consumo.

## 12. Qualidade, auditoria e observabilidade

### Bronze Quality Gate

Deverá validar, quando aplicável:

- status HTTP;
- legibilidade do payload;
- content type;
- presença da metadata mínima;
- checksum;
- rastreabilidade por `run_id`;
- compatibilidade inicial com o contrato GBFS.

Falhas críticas deverão impedir o avanço do objeto afetado, gerar auditoria e preservar o payload recebido quando tecnicamente possível. A política exata para payloads ilegíveis permanece **Not defined / TBD**.

### Silver Quality Gate

Deverá validar:

- schema explícito;
- campos obrigatórios;
- tipos;
- unicidade e deduplicação;
- regras temporais;
- regras geográficas, quando aplicáveis;
- reconciliação com a Bronze.

Registros válidos poderão ser publicados. Registros inválidos deverão seguir para Quarantine com motivo, regra violada, `run_id` e referência ao objeto de origem. Limites para bloqueio total ou publicação parcial permanecem **Not defined / TBD**.

### Gold Quality Gate

Deverá validar:

- regras de negócio documentadas;
- consistência das agregações;
- reconciliação de volumes;
- consistência das métricas;
- condição de publicação.

Uma falha crítica deverá impedir a publicação da nova Gold e a atualização das views correspondentes.

### Métricas operacionais

- duração por tarefa;
- status da execução;
- quantidade de tentativas;
- bytes recebidos e gravados;
- tempo desde a última atualização da fonte;
- quantidade de feeds descobertos;
- erros HTTP por endpoint.

### Métricas de dados

- registros lidos, válidos, rejeitados e gravados;
- percentual de nulos em campos obrigatórios;
- duplicidades por chave candidata;
- timestamps fora de faixa;
- coordenadas inválidas, quando existentes;
- diferença de volume entre camadas;
- atraso entre timestamp da fonte e ingestão.

### Auditoria e rastreabilidade

Cada saída deverá ser associada ao `run_id`, à versão do código e aos objetos de origem. Audit e Quality Metrics deverão ser persistidos localmente no MinIO, em formato ainda **Not defined / TBD**.

Quando disponíveis, os registros deverão conter:

- `run_id`;
- versão do código ou pipeline;
- objetos de origem e destino;
- contagens de leitura, escrita e rejeição;
- resultados das regras;
- duração e status;
- feed e entidade;
- versão de schema;
- status da atualização das views.

Essa capacidade representa auditoria e rastreabilidade técnica. O projeto não deve declarar full data lineage sem evidência adicional.

Logs e metadados do Airflow são operacionais e não substituem Audit e Quality Metrics.

## 13. Segurança e configuração

- Credenciais nunca devem ser commitadas.
- `.env` deve permanecer ignorado.
- `.env.example` deve conter apenas nomes e valores fictícios.
- Chaves da API, se exigidas, devem ser tratadas como secrets.
- Logs não devem imprimir tokens ou payloads sensíveis.
- O princípio de menor privilégio será usado para acesso ao MinIO.
- Dados brutos não serão publicados no GitHub sem validação dos termos de uso.
- Configurações reais devem ficar separadas dos arquivos de exemplo versionados.

Variáveis inicialmente previstas:

```dotenv
DOTT_GBFS_DISCOVERY_URL=https://gbfs.api.ridedott.com/public/v2/lyon/gbfs.json
MINIO_ENDPOINT=http://minio:9000
MINIO_ACCESS_KEY=change_me
MINIO_SECRET_KEY=change_me
MINIO_BUCKET=datalake
AIRFLOW_UID=50000
PIPELINE_ENV=dev
```

O endpoint `http://minio:9000` pressupõe comunicação entre containers na rede do Docker Compose. A configuração de acesso pelo host poderá usar endpoint diferente e deverá ser documentada separadamente.

## 14. Estratégia de testes

### Testes unitários

- parsing do feed de descoberta;
- normalização de nomes;
- conversão de timestamps;
- geração de caminhos;
- validações de schema;
- regras de deduplicação;
- cálculo de checksum.

### Testes de integração

- leitura controlada da API e tratamento de respostas;
- escrita e leitura no MinIO;
- leitura Bronze pelo Spark;
- gravação Silver e Gold em Parquet;
- consulta dos arquivos pelo DuckDB;
- execução de uma DAG de teste;
- persistência após reinicialização dos containers.

### Testes de qualidade de dados

- campos obrigatórios não nulos;
- unicidade de chaves candidatas;
- integridade entre entidades;
- validade de latitude e longitude;
- coerência temporal;
- atualização do feed dentro do limite esperado;
- reconciliação de volumes entre camadas.

### Testes de contrato

Uma amostra controlada deverá validar se a estrutura retornada é compatível com o contrato GBFS esperado. Mudanças devem ser detectadas antes de corromper camadas posteriores.

### Integração contínua

O GitHub Actions deverá executar, conforme a maturidade do projeto:

- lint;
- testes unitários;
- testes de contrato;
- testes de qualidade com fixtures;
- testes de integração viáveis;
- importação e validação básica das DAGs;
- validação básica da documentação e do Mermaid.

## 15. Execução local planejada

Os comandos abaixo representam a interface pretendida e serão implementados ao longo do projeto.

### Pré-requisitos

- Git;
- Docker e Docker Compose;
- Python 3.14.10 para desenvolvimento local, sujeito à compatibilidade final da stack;
- Java compatível com a versão escolhida do Spark, quando necessário;
- CPU, memória e armazenamento suficientes para os containers locais.

As versões finais de Python, Java, Spark e Airflow deverão ser validadas em conjunto antes de serem fixadas. Os requisitos mínimos de CPU, memória e disco permanecem **Not defined / TBD**.

### Configuração

```bash
git clone <URL_DO_REPOSITORIO>
cd dott-lyon-medallion-pipeline
cp .env.example .env
```

### Subir a infraestrutura

```bash
docker compose -f infrastructure/docker/docker-compose.yml up -d
```

A inicialização deverá criar buckets e prefixos necessários de forma idempotente.

### Executar testes

```bash
make test
```

### Executar lint

```bash
make lint
```

### Executar uma ingestão local

```bash
make ingest
```

### Encerrar os serviços

```bash
docker compose -f infrastructure/docker/docker-compose.yml down
```

O encerramento sem remoção de volumes deverá preservar os dados. O uso de `docker compose down -v` remove volumes e deverá ser documentado como operação destrutiva.

## 16. Operação, idempotência e reprocessamento

### Idempotência

Uma nova tentativa da mesma execução não deve duplicar dados. O mecanismo inicial combinará `run_id`, feed, timestamp de referência e checksum. A regra exata será definida por entidade após o profiling.

Deverão ser definidos antes da publicação de cada camada:

- chave de idempotência;
- comportamento em retry;
- modo de escrita;
- prevenção de sobrescrita da Bronze;
- substituição segura de partições Silver e Gold;
- estratégia de atualização das views.

### Reprocessamento

Os jobs deverão receber parâmetros como:

- data inicial e final;
- `run_id`;
- feed ou entidade;
- camada de origem e destino;
- modo de escrita;
- opção de validação sem persistência.

Silver e Gold deverão ser reconstruíveis a partir da Bronze.

### Falhas e tentativas

- Erros HTTP transitórios poderão receber retry com espera progressiva.
- Erros de autenticação, licença ou schema não devem ficar em retry infinito.
- Uma falha crítica de qualidade deve impedir a publicação na Gold.
- Dados rejeitados devem ser rastreáveis e nunca silenciosamente descartados.
- Falha no refresh não deve invalidar a última versão estável das views.

### Recuperação

Políticas de backup, restauração, perda de volumes, reconstrução das camadas e recuperação do catálogo DuckDB permanecem **Not defined / TBD** e deverão ser documentadas em `docs/operations.md`.

## 17. Roadmap local

Este roadmap deve ser seguido em ordem. Cada fase contém um objetivo, passos sequenciais, verificações, critério de conclusão e a próxima fase liberada. Uma fase só deve ser considerada concluída quando todos os itens obrigatórios e o respectivo gate de saída estiverem atendidos.

### Legenda de status

- `[x]` Implementado e coberto pelo estado atual do código.
- `[~]` Parcialmente implementado ou precisa de correção/complemento.
- `[ ]` Ainda não implementado.
- **Gate de saída:** condição obrigatória para avançar.

---

### Fase 0: alinhar documentação, ambiente e contratos básicos

**Objetivo:** garantir que o projeto tenha uma base reproduzível e que a documentação descreva o que realmente existe.

1. `[x]` Definir a fonte Dott Lyon e o endpoint de descoberta GBFS.
2. `[x]` Definir a arquitetura local-first e as responsabilidades de Bronze, Silver e Gold.
3. `[x]` Criar a estrutura inicial do repositório, o pacote `dott_pipeline`, testes e Makefile.
4. `[x]` Corrigir divergências entre documentação e código.
5. `[ ]` Fixar dependências e versões compatíveis em `requirements.txt` ou nas dependências do `pyproject.toml`.
6. `[ ]` Criar ou revisar `.env.example` com valores fictícios e documentar a variável `DOTT_GBFS_DISCOVERY_URL`.
7. `[ ]` Criar `docs/data-contracts.md` com o contrato mínimo do discovery, dos feeds e da metadata Bronze.
8. `[ ]` Criar o backlog no GitHub Issues, com uma issue por fase e subtarefas equivalentes aos passos deste roadmap.

**Verificações:**

```bash
make install
make check
```

**Gate de saída:** ambiente criado do zero, pacote importável, lint, typecheck e testes passando; README, caminhos, nomes e versões sem contradições conhecidas.

---

### Fase 1: concluir e endurecer a ingestão Bronze local

**Objetivo:** executar uma coleta completa e confiável em disco local antes de introduzir MinIO, Spark ou Airflow.

1. `[x]` Descobrir feeds dinamicamente pelo `gbfs.json`.
2. `[x]` Usar um único `run_id` para o catálogo e todos os feeds da mesma execução.
3. `[x]` Validar a estrutura mínima do discovery, de cada referência de feed e do payload retornado.
4. `[x]` Gerar metadata com horários UTC, status HTTP, content type, tamanho, checksum, contagem e versão da pipeline.
5. `[x]` Persistir `payload.json` e `metadata.json` em caminho particionado por feed, data de ingestão e `run_id`.
6. `[~]` Completar o cliente HTTP:
    - tratar `HTTPError`, JSON inválido e content type inesperado com erros próprios e mensagens úteis;
    - adicionar retry apenas para falhas transitórias, como timeout, conexão, HTTP 429 e HTTP 5xx;
    - aplicar backoff exponencial com limite de tentativas;
    - não repetir indefinidamente erros 4xx não transitórios.
7. `[ ]` Preservar, quando tecnicamente possível, o corpo recebido antes da validação de conteúdo, separando “captura” de “aceitação para processamento”.
8. `[ ]` Implementar logging estruturado contendo pelo menos `run_id`, `feed_name`, URL, etapa, duração e status.
9. `[ ]` Tornar a ingestão testável como fluxo completo, movendo a lógica principal para uma função parametrizável, sem depender diretamente de variáveis globais.
10. `[ ]` Adicionar testes para:
    - JSON inválido;
    - content type incorreto;
    - HTTP 429, 500 e 404;
    - retry e esgotamento das tentativas;
    - descoberta sem feeds ou com lista inválida;
    - execução completa com múltiplos feeds simulados;
    - falha em um feed sem perda da rastreabilidade da execução.
11. `[ ]` Executar uma ingestão real controlada e registrar quais feeds foram encontrados, seus schemas, volumes aproximados, TTL e timestamps.

**Verificações:**

```bash
make check
make ingest
```

Após `make ingest`, verificar para cada feed coletado:

- existência de `payload.json` e `metadata.json`;
- mesmo `run_id` em toda a execução;
- checksum compatível com o payload;
- ausência de sobrescrita de execuções anteriores;
- logs suficientes para explicar sucesso ou falha de cada endpoint.

**Gate de saída:** uma execução completa produz snapshots auditáveis de todos os feeds válidos; falhas HTTP, JSON e contrato são previsíveis, testadas e não deixam resultados silenciosamente incompletos.

---

### Fase 2: migrar a Bronze para MinIO e criar o Data Lake local

**Objetivo:** persistir Bronze, Quarantine e Audit em object storage S3-compatible sem acoplar a ingestão ao filesystem.

1. `[ ]` Criar `infrastructure/docker/docker-compose.yml` inicialmente apenas com MinIO e seu volume persistente.
2. `[ ]` Criar uma rotina idempotente para o bucket `datalake` e os prefixos lógicos `bronze/`, `silver/`, `gold/`, `quarantine/` e `audit/`.
3. `[ ]` Criar uma interface de storage comum e duas implementações:
    - filesystem, útil para testes unitários;
    - MinIO/S3, usada no ambiente integrado.
4. `[ ]` Configurar endpoint, bucket e credenciais exclusivamente por variáveis de ambiente.
5. `[ ]` Adaptar `save_snapshot` para persistir no backend configurado sem alterar o contrato de `payload.json` e `metadata.json`.
6. `[ ]` Definir comportamento de tentativa repetida:
    - não sobrescrever objetos Bronze existentes;
    - reconhecer colisão de chave;
    - comparar checksum quando necessário;
    - registrar o resultado na auditoria.
7. `[ ]` Implementar leitura do objeto gravado e validação pós-escrita.
8. `[ ]` Criar testes de integração com MinIO para escrita, leitura, listagem, colisão e credenciais inválidas.
9. `[ ]` Reiniciar os containers e comprovar que os objetos permanecem disponíveis.
10. `[ ]` Documentar acesso pelo host e pela rede do Docker, incluindo a diferença entre os endpoints utilizados em cada contexto.

**Verificações:**

```bash
docker compose -f infrastructure/docker/docker-compose.yml up -d
make check
make ingest
```

Executar também um teste de persistência: ingerir, reiniciar o MinIO sem remover volumes e confirmar que os objetos e checksums permanecem iguais.

**Gate de saída:** a ingestão escreve e relê snapshots no MinIO; execuções anteriores não são sobrescritas; os dados sobrevivem à reinicialização dos containers; testes de integração passam.

---

### Fase 3: modelar e implementar a Silver

**Objetivo:** converter os snapshots Bronze em entidades Parquet tipadas, rastreáveis e adequadas para análise histórica.

1. `[ ]` Fazer profiling de cada feed realmente coletado e registrar:
    - estrutura e cardinalidade;
    - campos obrigatórios e opcionais;
    - chaves candidatas;
    - tipos observados;
    - timestamps e unidade de epoch;
    - coordenadas e domínios de valores;
    - frequência de mudança e possíveis duplicidades.
2. `[ ]` Selecionar as entidades Silver da primeira versão. Começar pelo menor conjunto que responda às perguntas analíticas prioritárias.
3. `[ ]` Documentar em `docs/data-contracts.md`, para cada entidade:
    - schema explícito;
    - chave de negócio;
    - chave de idempotência;
    - campos obrigatórios;
    - regras de transformação;
    - estratégia de deduplicação;
    - particionamento;
    - regras críticas e não críticas.
4. `[ ]` Fixar versões compatíveis de Java, Spark e PySpark e criar um teste mínimo de inicialização do Spark.
5. `[ ]` Implementar leitura Bronze pelo Spark usando seleção explícita de objetos ou intervalo de ingestão.
6. `[ ]` Implementar normalização, conversão UTC e colunas técnicas, incluindo pelo menos `run_id`, referência ao objeto Bronze, horário de ingestão, horário de processamento e versão de schema.
7. `[ ]` Implementar deduplicação determinística e modo de escrita idempotente.
8. `[ ]` Implementar Quarantine em nível de registro, contendo registro original, regra violada, motivo, `run_id`, entidade e objeto Bronze de origem.
9. `[ ]` Gravar candidatos Silver em Parquet e validar antes da publicação definitiva.
10. `[ ]` Implementar o Silver Quality Gate:
    - conformidade de schema e tipos;
    - não nulidade dos campos obrigatórios;
    - unicidade da chave definida;
    - regras temporais e geográficas aplicáveis;
    - reconciliação entre lidos, válidos e rejeitados.
11. `[ ]` Publicar a partição Silver apenas quando o gate permitir; em falha crítica, preservar a última partição válida.
12. `[ ]` Criar testes unitários, de qualidade e integração com fixtures válidas, inválidas e duplicadas.
13. `[ ]` Reprocessar a mesma Bronze duas vezes e comparar contagens e chaves para comprovar idempotência.

**Gate de saída:** para cada entidade selecionada, `lidos = publicados + rejeitados` conforme a regra documentada; reprocessamento não duplica registros; todo registro Silver ou Quarantine aponta para sua origem Bronze.

---

### Fase 4: construir produtos Gold e publicação segura

**Objetivo:** produzir tabelas analíticas estáveis e reconciliadas para responder perguntas de negócio definidas.

1. `[ ]` Escolher de três a cinco perguntas analíticas e registrar para cada uma a métrica, granularidade, dimensões, filtros e usuário consumidor.
2. `[ ]` Definir os primeiros produtos Gold a partir das entidades Silver existentes, evitando criar tabelas para dados ainda indisponíveis.
3. `[ ]` Documentar grão, chave, medidas, dimensões, fórmula e periodicidade de cada produto.
4. `[ ]` Implementar transformações Silver → Gold com Spark SQL ou DataFrames.
5. `[ ]` Criar dimensão de tempo e outras dimensões apenas quando trouxerem uso analítico real.
6. `[ ]` Implementar o Gold Quality Gate:
    - unicidade no grão declarado;
    - reconciliação com a Silver;
    - ausência de métricas impossíveis, como contagens negativas;
    - consistência entre totais e subdivisões;
    - cobertura temporal esperada.
7. `[ ]` Publicar primeiro em uma área candidata ou temporária.
8. `[ ]` Promover para o prefixo Gold estável somente após o gate completo.
9. `[ ]` Em falha, manter a versão Gold anteriormente publicada e registrar a tentativa rejeitada.
10. `[ ]` Preencher `docs/data-dictionary.md` com definições, tipos, unidades e exemplos válidos.
11. `[ ]` Criar testes com cálculos manuais pequenos para validar as principais agregações.

**Gate de saída:** cada produto Gold responde a uma pergunta documentada, possui grão e fórmula explícitos, reconcilia com a Silver e não substitui uma versão válida quando a nova execução falha.

---

### Fase 5: criar a camada de consumo no DuckDB

**Objetivo:** estabelecer um contrato SQL estável sobre os arquivos Gold publicados.

1. `[ ]` Decidir e documentar se o DuckDB acessará o MinIO diretamente via compatibilidade S3 ou por sincronização local controlada.
2. `[ ]` Criar um arquivo de catálogo DuckDB persistente, caso essa estratégia seja adotada.
3. `[ ]` Criar uma view por produto Gold com nomes e tipos estáveis.
4. `[ ]` Implementar refresh transacional ou estratégia equivalente para que consumidores nunca apontem para uma publicação incompleta.
5. `[ ]` Validar contagens e métricas principais entre Parquet Gold e views.
6. `[ ]` Testar comportamento quando o refresh falha e confirmar que a última view válida continua consultável.
7. `[ ]` Documentar consultas de exemplo e conexão por um cliente SQL gratuito.
8. `[ ]` Conectar o Power BI Desktop apenas como consumidor opcional, sem torná-lo requisito de funcionamento.

**Gate de saída:** todas as views são consultáveis após reinicialização; seus resultados reconciliam com a Gold; uma falha de refresh não remove a última versão válida.

---

### Fase 6: implementar Audit, Quality Metrics e observabilidade mínima

**Objetivo:** permitir explicar cada execução sem depender apenas dos logs de uma ferramenta.

1. `[ ]` Definir o schema de auditoria por execução e por etapa.
2. `[ ]` Persistir no MinIO, no mínimo:
    - `run_id`, etapa, feed ou entidade e status;
    - início, fim e duração;
    - objetos de origem e destino;
    - registros lidos, válidos, rejeitados e gravados;
    - bytes processados;
    - regras executadas e resultados;
    - versão da pipeline e do schema;
    - erro classificado, quando houver;
    - status de publicação Gold e refresh das views.
3. `[ ]` Unificar a emissão de métricas em uma biblioteca reutilizável pelos jobs Python e PySpark.
4. `[ ]` Criar consultas ou relatório local para identificar última execução, falhas, rejeições, atraso da fonte e reconciliação entre camadas.
5. `[ ]` Definir limiares iniciais de alerta com base nas medições reais, e não em valores arbitrários.
6. `[ ]` Testar auditoria de sucesso, falha parcial, falha crítica e reprocessamento.

**Gate de saída:** usando apenas Audit e os objetos persistidos, é possível reconstruir o caminho de uma execução, localizar suas entradas e saídas e explicar por que ela foi publicada ou bloqueada.

---

### Fase 7: orquestrar ponta a ponta com Airflow

**Objetivo:** automatizar um fluxo que já funciona manualmente, sem mover lógica de transformação para a DAG.

1. `[ ]` Fixar versões compatíveis de Airflow, Python e providers.
2. `[ ]` Adicionar banco de metadados e serviços do Airflow ao Docker Compose com volumes persistentes e healthchecks.
3. `[ ]` Escolher e documentar executor e método de disparo dos jobs Python e PySpark.
4. `[ ]` Criar a DAG com tarefas equivalentes aos gates reais:
    - descoberta e ingestão Bronze;
    - validação Bronze;
    - Bronze → Silver;
    - Silver Quality Gate;
    - Silver → Gold;
    - Gold Quality Gate;
    - refresh DuckDB;
    - finalização da auditoria.
5. `[ ]` Configurar dependências para impedir avanço após falha crítica.
6. `[ ]` Configurar retries somente nas tarefas e erros transitórios apropriados.
7. `[ ]` Adicionar parâmetros para intervalo, `run_id`, feed, entidade, modo de escrita e dry run.
8. `[ ]` Implementar backfill e reprocessamento sem criar duplicidade.
9. `[ ]` Garantir que a DAG transporte apenas parâmetros e referências, nunca payloads de dados por XCom.
10. `[ ]` Criar testes de importação da DAG e testes controlados de sucesso, retry, falha de qualidade e retomada.
11. `[ ]` Confirmar que logs do Airflow complementam, mas não substituem, Audit e Quality Metrics.

**Gate de saída:** a DAG executa ponta a ponta; falhas críticas bloqueiam tarefas posteriores; retry e backfill são idempotentes; a última Gold e as views válidas permanecem disponíveis após uma execução malsucedida.

---

### Fase 8: consolidar Docker Compose e CI

**Objetivo:** reproduzir e validar o projeto automaticamente a partir de um clone limpo.

1. `[ ]` Completar o Docker Compose com MinIO, inicializador de buckets, Airflow, banco de metadados e componentes auxiliares necessários.
2. `[ ]` Adicionar healthchecks, dependências condicionais, limites de recursos e volumes nomeados.
3. `[ ]` Implementar `make setup`, `make up`, `make down`, `make ingest`, `make silver`, `make gold`, `make refresh-views`, `make check` e `make smoke-test`.
4. `[ ]` Criar GitHub Actions para lint, formatação verificada, typecheck, testes unitários, contrato e qualidade com fixtures.
5. `[ ]` Executar testes de integração no CI apenas quando forem determinísticos e tiverem serviços isolados.
6. `[ ]` Validar importação das DAGs e arquivos Mermaid/documentação.
7. `[ ]` Adicionar verificação para impedir commit de secrets e dados brutos não autorizados.
8. `[ ]` Testar o procedimento completo em um clone limpo.

**Gate de saída:** um novo ambiente executa setup, testes e smoke test pelas instruções documentadas; pull requests inválidas são bloqueadas pelo CI; nenhuma credencial real é necessária no repositório.

---

### Fase 9: maturidade operacional, recuperação e release

**Objetivo:** tornar a solução recuperável, sustentável e apresentável como projeto concluído.

1. `[ ]` Medir volume diário, quantidade e tamanho dos arquivos, duração dos jobs e uso de CPU/memória.
2. `[ ]` Ajustar particionamento e compactação com base nessas medições.
3. `[ ]` Definir retenção separada para Bronze, Silver, Gold, Quarantine, Audit e logs.
4. `[ ]` Implementar limpeza controlada com dry run, escopo explícito e proteção da Bronze.
5. `[ ]` Testar cenários de recuperação:
    - reconstrução de Silver e Gold a partir da Bronze;
    - perda do catálogo DuckDB;
    - reinicialização dos serviços;
    - restauração dos volumes ou objetos;
    - replay de uma execução específica.
6. `[ ]` Criar `docs/operations.md` com setup, operação diária, backfill, recuperação e ações destrutivas.
7. `[ ]` Criar troubleshooting para falhas HTTP, schema incompatível, MinIO indisponível, Spark sem recursos, DAG quebrada e refresh DuckDB malsucedido.
8. `[ ]` Fazer revisão final de segurança, licença dos dados e conteúdo versionado.
9. `[ ]` Atualizar README, arquitetura, contratos, dicionário e changelog para refletir o estado implementado.
10. `[ ]` Criar uma release versionada e, somente após a estabilização, um dashboard opcional.

**Gate de saída:** o projeto atende aos critérios de sucesso, pode ser reproduzido a partir de um clone limpo, sobrevive aos testes de falha e recuperação e possui documentação operacional suficiente para execução sem conhecimento implícito.

## 18. Critérios de sucesso

O projeto será considerado funcional quando:

- uma execução puder descobrir e coletar os feeds configurados;
- o payload original e a metadata forem preservados na Bronze;
- Silver e Gold puderem ser reconstruídas a partir da Bronze;
- execuções repetidas não criarem duplicações indevidas;
- falhas críticas interromperem a publicação;
- dados rejeitados forem persistidos e rastreáveis;
- métricas de volume e qualidade forem registradas;
- Audit e Quality Metrics forem persistidos localmente;
- arquivos Gold puderem ser consultados por views SQL no DuckDB;
- a última versão válida das views permanecer disponível após falhas críticas;
- o ambiente puder ser reproduzido com Docker Compose e instruções documentadas;
- os volumes necessários preservarem o estado após reinicialização;
- testes automatizados passarem no GitHub Actions;
- nenhuma credencial ou dado proibido estiver versionado;
- nenhuma tecnologia paga ou serviço de nuvem for obrigatório.

## 19. Limitações conhecidas

- O feed representa snapshots e não necessariamente viagens concluídas.
- A disponibilidade da origem está fora do controle do projeto.
- Endpoints e schemas podem mudar.
- Coletas locais dependem de a máquina estar ligada e conectada.
- A granularidade histórica dependerá da frequência de coleta, dos termos de uso e da capacidade local.
- CPU, memória, armazenamento e I/O da máquina limitam concorrência, retenção e desempenho.
- A arquitetura não possui alta disponibilidade por padrão.
- O projeto usa Spark para fins de aprendizado mesmo que o volume inicial possa ser processado por ferramentas menores.
- PySpark adiciona overhead de memória, inicialização e compatibilidade com Java.
- Arquivos pequenos podem reduzir a eficiência e exigir compactação.
- Airflow adiciona banco de metadados, configuração e containers ao ambiente.
- Backup, recuperação e retenção dependem de políticas locais ainda não definidas.
- O acesso do DuckDB ao MinIO e a persistência do catálogo ainda precisam ser definidos.
- Power BI Desktop é opcional e não será a única forma de consumo.

## 20. Licença e uso dos dados

O código deste repositório poderá ser licenciado separadamente dos dados. A presença de uma licença de software não concede direitos sobre os dados da Dott.

Antes de coletar, armazenar, publicar ou redistribuir os dados:

- consulte a página oficial do dataset;
- consulte os termos vigentes da API da Dott;
- confirme se chave ou autorização é necessária;
- não publique credenciais;
- não versione dados brutos sem permissão;
- revise limites de uso, retenção e redistribuição.

Até a definição final, o arquivo `LICENSE` deste scaffold contém um aviso de licença pendente, e não uma autorização de uso ampla.

## 21. Autor

**Gustavo Balbino Dos Santos**

Projeto desenvolvido para estudo e portfólio em Engenharia de Dados, com foco em pipelines, arquitetura Medalhão, processamento com PySpark e Spark SQL, orquestração local com Apache Airflow, object storage com MinIO, serving SQL com DuckDB, qualidade, testes e reprodutibilidade com Docker Compose.
