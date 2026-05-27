# iFood Data Architect Case

## Projeto: Pipeline de Ingestão, Tratamento e Análise de Dados de Táxis NYC

Este projeto implementa um pipeline de dados completo, desde a ingestão de arquivos Parquet da NYC TLC até a camada analítica (gold), utilizando Databricks e Unity Catalog como tecnologia de metadados.

---

## Estrutura do Projeto

```
ifood-case/
  src/
    trip_records_ingestor         # Ingestão dos dados para a landing zone (Volumes)
    trip_records_bronze           # Criação das tabelas bronze (dados crus unificados por cor)
    trip_records_silver           # Padronização, enriquecimento e filtragem dos dados (silver)
    trip_records_gold             # Consolidação e seleção dos campos analíticos (gold)
  analysis/
    trip_records_analytics        # Queries e análises para responder às perguntas do case
  README.md
  requirements.txt
```

---

## Como Executar

### 1. **Pré-requisitos**
- Ambiente Databricks (Community ou Enterprise)
- Unity Catalog habilitado (para uso de Volumes)
- Python 3.x
- Instalar dependências do `requirements.txt`

### 2. **Ingestão dos Dados**
- Execute o script `src/trip_records_ingestor` para baixar os arquivos Parquet da NYC TLC e salvar na landing zone (`/Volumes/workspace/default/landing_zone/`).

### 3. **Criação das Camadas**
- Execute, na ordem:
  1. `src/trip_records_bronze` — Cria as tabelas bronze a partir dos arquivos da landing zone.
  2. `src/trip_records_silver` — Padroniza, enriquece e filtra os dados conforme o dicionário de dados.
  3. `src/trip_records_gold` — Consolida os dados para consumo analítico.

### 4. **Análise e Respostas**
- Execute `analysis/trip_records_analytics` para rodar as queries analíticas e responder às perguntas do case.

---

## Metadados

- **Tecnologia de metadados:** Unity Catalog do Databricks.
- Todos os schemas, tabelas e permissões são gerenciados centralmente pelo Unity Catalog.
- As tabelas possuem descrições para facilitar a compreensão do pipeline.

---

## Observações

- O pipeline foi desenvolvido para ser facilmente adaptável a novos meses/anos de dados.
- O filtro de datas é aplicado na camada silver para garantir qualidade e consistência.
- Para produção, recomenda-se automatizar a descoberta de novos arquivos na landing zone.

---

## Dicionário de Dados

> Consulte os arquivos oficiais da NYC TLC para detalhes completos dos campos:
> - [Yellow Taxi Data Dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)
> - [Green Taxi Data Dictionary](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_green.pdf)

---

## Como rodar localmente

1. Clone este repositório:
   ```
   git clone https://github.com/lucaslobo-art/ifood-case.git
   cd ifood-case
   ```

2. Instale as dependências:
   ```
   pip install -r requirements.txt
   ```

3. Siga as instruções de execução acima para rodar cada etapa do pipeline.
