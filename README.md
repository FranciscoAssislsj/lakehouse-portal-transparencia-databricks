# Lakehouse Portal da Transparência - Databricks

**Pipeline de dados de ponta a ponta no Databricks que extrai as emendas parlamentares da API autenticada do Portal da
Transparência (CGU), em arquitetura medalhão sobre Delta Lake e Unity Catalog, com qualidade de dados bloqueante e
a chave de API guardada em secret, nunca no código.**

> 🚧 **Projeto em desenvolvimento.** A extração, a Bronze e o código da Silver estão prontos; a Gold e o job no
> bundle estão em construção. Veja o [status](#status).

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?logo=delta&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139?logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Status](https://img.shields.io/badge/status-em_desenvolvimento-yellow)

---

## Sumário

- [Status](#status)
- [1. Contexto e pergunta de negócio](#1-contexto-e-pergunta-de-negócio)
- [2. Escopo](#2-escopo)
- [3. Arquitetura](#3-arquitetura)
- [4. Stack](#4-stack)
- [5. Camadas em detalhe](#5-camadas-em-detalhe)
- [6. Decisões de engenharia](#6-decisões-de-engenharia)
- [7. Modelo de dados](#7-modelo-de-dados)
- [8. Qualidade de dados](#8-qualidade-de-dados)
- [9. Segurança da chave de API](#9-segurança-da-chave-de-api)
- [10. Como executar](#10-como-executar)
- [11. Limitações conhecidas](#11-limitações-conhecidas)
- [12. Roadmap](#12-roadmap)
- [13. Estrutura do repositório](#13-estrutura-do-repositório)

---

## Status

| Etapa | Situação |
|---|---|
| Extração API → landing, com conferência landing × API | ✅ pronta (2024: API 6.990 = landing 6.990) |
| Bronze com Auto Loader, parametrizada por ano | ✅ pronta (Bronze 6.990 = landing 6.990; 2ª execução = 0 linhas) |
| Silver com contrato, regras de qualidade e `MERGE` | 🟡 código pronto, em validação |
| Gold (≥ 2 tabelas em SQL) | ⏳ em construção |
| Job no Databricks Asset Bundle (`dev`/`prod`) | ⏳ em construção |

---

## 1. Contexto e pergunta de negócio

Emendas parlamentares são a parte do orçamento federal que deputados, senadores, bancadas e comissões direcionam.
O dinheiro passa por três etapas: é **empenhado** (reservado), **liquidado** (entrega conferida) e **pago**. O que
é empenhado nem sempre chega a ser pago.

> **Quanto do valor empenhado em emendas parlamentares foi de fato pago, por área de governo (função) e por ano?**

O objetivo é entregar uma base analítica que seja:

- **confiável**: cada camada confere sua contagem com a anterior e com a própria API, e a task falha se não bater;
- **idempotente**: reprocessar não duplica nem altera dado;
- **segura**: a chave da API nunca aparece em código, configuração, saída ou histórico do Git;
- **parametrizada**: um ano novo é um parâmetro, não um notebook copiado; o catálogo muda por ambiente.

## 2. Escopo

| Item | Definição |
|---|---|
| Fonte | [API de dados do Portal da Transparência](https://api.portaldatransparencia.gov.br/) (CGU), endpoint `/api-de-dados/emendas` |
| Autenticação | Chave gratuita no header `chave-api-dados` |
| Fatia | Ano (widget `ano`); validados até agora: 2024 e 2025 |
| Volume | ~7 mil registros por ano (2024: 6.990; 2025: 6.310), 15 por página |
| Grão final | Uma linha por **emenda × local de gasto**, no retrato mais recente |
| Fora do escopo, por ora | Histórico de mudanças na Silver (SCD Tipo 2), agendamento e dashboard |

---

## 3. Arquitetura

```mermaid
flowchart LR
    API[API Portal da Transparência<br/>header chave-api-dados]
    SEC{{Secret no Unity Catalog}}

    subgraph Bronze["Bronze · dado bruto"]
        L[/Volume landing<br/>1 JSON por página/]
        B[(emendas_raw)]
    end

    subgraph Silver["Silver · dado confiável"]
        S[(emendas<br/>CDF ligado)]
    end

    subgraph Gold["Gold · dado de negócio (em construção)"]
        G[(tabelas de execução<br/>por função e ano)]
    end

    SEC -.->|dbutils.secrets.get| API
    API -->|requests + retry<br/>conferência antes de gravar| L
    L -->|Auto Loader<br/>availableNow| B
    B -->|última foto do ano<br/>+ regras de DQ + MERGE| S
    S -->|Spark SQL<br/>CREATE OR REPLACE| G
```

Tudo fica num catálogo do **Unity Catalog** definido por ambiente (`emendas_dev` no desenvolvimento), com os schemas
`bronze`, `silver` e `gold`. Arquivos brutos e checkpoints ficam em **Volumes** (`bronze.landing` e
`bronze.checkpoints`).

| Camada | Responsabilidade | Estratégia de escrita | Técnica principal |
|---|---|---|---|
| **Bronze** | Guardar cada extração exatamente como veio (o "álbum de fotos") | Append incremental | Auto Loader, `trigger(availableNow)`, um checkpoint por ano |
| **Silver** | Retrato atual: uma linha por emenda × local, valores numéricos | Upsert e exclusão por ano | Contrato explícito, regras de DQ, `row_number`, `MERGE`, Change Data Feed |
| **Gold** | Respostas à pergunta de negócio | Recomputação total | Spark SQL, `CREATE OR REPLACE` |

---

## 4. Stack

| Categoria | Tecnologias |
|---|---|
| Plataforma | Databricks Free Edition, compute **serverless** (environment version 6) |
| Governança | Unity Catalog: catálogo, schemas, Volumes, Secrets, comentários, chave primária informativa |
| Processamento | PySpark, Spark SQL, Structured Streaming |
| Armazenamento | Delta Lake: `MERGE`, Change Data Feed, `DESCRIBE HISTORY` |
| Ingestão | Python `requests` (extração) e Auto Loader (carga) |
| Orquestração e IaC | Lakeflow Jobs e Databricks Asset Bundles *(em construção)* |
| Versionamento | Git e GitHub, fluxo `develop` → `main` via pull request |

---

## 5. Camadas em detalhe

### 5.1 Extração: API → landing ([src/01_bronze.py](src/01_bronze.py))

- A chave é lida do secret com `dbutils.secrets.get` e enviada no header `chave-api-dados`.
- `chamar()` repete só quando vale a pena: **429** e **5xx**, com espera de 1, 2, 4, 8 s (`2**i`). Outros 4xx
  (chave ou URL erradas) falham na hora. Há uma pausa de 0,7 s entre chamadas para respeitar o limite de
  ~90 requisições por minuto.
- A API **não informa o total**: o notebook pede página por página até vir uma vazia.
- Tudo fica em memória e **só é gravado depois de conferido**: pelo menos 1 registro, nenhuma página incompleta no
  meio e nenhum registro de outro ano. Depois de gravar, os arquivos são relidos e a contagem precisa bater com a API.
- Caminho determinístico: `landing/emendas/ano=AAAA/extracao=AAAA-MM-DD/pagina_NNNN.json`. Cada dia de extração é
  uma "foto" completa do ano; rodar duas vezes no mesmo dia regrava a mesma pasta.

### 5.2 Bronze: landing → Delta ([src/01_bronze.py](src/01_bronze.py))

O Auto Loader lê só a pasta do ano, com `trigger(availableNow=True)`: processa o que é novo e para. Uma tabela
(`emendas_raw`) recebe todos os anos, com **um checkpoint por ano**, o que permite reprocessar um ano sozinho. A pasta
`extracao=` vira coluna, e cada linha ganha `_ingested_at` e `_source_file`. A segunda execução ingere **0 linhas**.

### 5.3 Silver: Bronze → retrato atual ([src/02_silver.py](src/02_silver.py))

1. Cria a tabela com **schema explícito** (contrato) antes de qualquer dado.
2. Lê só a **última foto** do ano (`extracao` mais recente).
3. Converte os valores, que chegam como texto (`"14.588.000,00"`), para `DECIMAL(18,2)`.
4. Aplica as [regras de qualidade](#8-qualidade-de-dados).
5. Faz o `MERGE` por chave: atualiza o que mudou, insere o que é novo e apaga o que sumiu da foto, **só no ano
   processado**. Roda o `MERGE` uma segunda vez para provar que ele afeta **0 linhas**.

### 5.4 Gold: Silver → respostas *(em construção)*

Tabelas 100% SQL, com `CREATE OR REPLACE TABLE ... COMMENT`, respondendo ao percentual pago sobre o empenhado por
função e por ano, com a soma conferida contra a Silver.

---

## 6. Decisões de engenharia

As decisões abaixo saíram do perfil do dado real, não de suposições.

| Decisão | Por quê |
|---|---|
| **Grão = emenda × local de gasto**, chave `(codigo_emenda, localidade_gasto)` | Em 2024 há 6.990 linhas e só 6.986 códigos: 4 emendas aparecem em 2 locais. O par é único nas 6.990 linhas (e nas 6.310 de 2025) |
| **Versão = data da extração** (`_ingested_at`) | A API não tem campo de "última atualização" |
| **Bronze = álbum, Silver = retrato** | A Bronze guarda todas as fotos (histórico); a Silver mostra só o estado atual (SCD Tipo 1) |
| **Silver lê só a última foto** | Cada foto é completa: a mais recente já tem o estado atual de todas as emendas do ano |
| `WHEN NOT MATCHED BY SOURCE AND t.ano = <ano> THEN DELETE` | Se uma emenda some ou muda de local na fonte, a Silver não pode contá-la duas vezes; o filtro de ano protege os outros anos |
| Valores em `DECIMAL(18,2)` | Dinheiro com centavos exatos; `double` arredonda |
| Linhas com execução fora de ordem ficam na Silver, marcadas | É dado oficial; tirar esconderia dinheiro real |
| Change Data Feed ligado na criação | Ele só registra mudanças a partir de quando é ligado |
| Catálogo como parâmetro | Nenhum nome de catálogo fixo no código; `dev` e `prod` ficam isolados também nos dados |

---

## 7. Modelo de dados

### Bronze · `<catalogo>.bronze.emendas_raw`

Uma linha por registro da API, como veio (valores em texto), mais `extracao`, `_ingested_at` e `_source_file`.

### Silver · `<catalogo>.silver.emendas`

Uma linha por emenda × local de gasto. Todas as colunas têm `COMMENT` no Unity Catalog.

| Coluna | Tipo | Descrição |
|---|---|---|
| `codigo_emenda` 🔑 | STRING | Código da emenda (12 dígitos, começa pelo ano) |
| `localidade_gasto` 🔑 | STRING | Município, UF, "Nacional" ou "MÚLTIPLO" |
| `ano` | INT | Ano da emenda (a fatia) |
| `numero_emenda`, `tipo_emenda`, `autor` | STRING | Identificação e autoria |
| `funcao`, `subfuncao` | STRING | Área e subárea de governo |
| `valor_empenhado`, `valor_liquidado`, `valor_pago` | DECIMAL(18,2) | As três etapas do gasto |
| `valor_resto_inscrito`, `valor_resto_cancelado`, `valor_resto_pago` | DECIMAL(18,2) | Restos a pagar |
| `alerta_execucao` | BOOLEAN | Regra 3: `true` quando não vale pago ≤ liquidado ≤ empenhado |
| `extracao` | DATE | Dia da foto de onde veio a linha |
| `_ingested_at` | TIMESTAMP | Quando entrou na Bronze (UTC); versão usada no `MERGE` |

### Gold · `<catalogo>.gold.*` *(em construção)*

---

## 8. Qualidade de dados

As regras vieram do perfil da Bronze (primeira foto, 08/12) e cada uma tem um destino decidido.

| # | Regra | Violações (perfil) | Destino |
|---|---|---|---|
| 1 | Chave `(codigo_emenda, localidade_gasto)` única na foto | 0 | **Falhar** a task |
| 2 | Todo valor em texto converte para número | 0 | **Falhar** a task |
| 3 | pago ≤ liquidado ≤ empenhado | 2024: 5 · 2025: 0 | **Marcar** em `alerta_execucao` |
| 4 | O `MERGE` não pode apagar mais de 5% das linhas do ano | trava preventiva | **Falhar** antes de apagar |

Conferências de reconciliação, todas bloqueantes (`assert`):

| Ponto | Conferência |
|---|---|
| Extração | Registros recebidos = registros gravados na landing |
| Bronze | Linhas do ano na Bronze = linhas do ano na landing |
| Silver | Linhas e soma de `valor_pago` na Silver = última foto da Bronze; 2º `MERGE` = 0 linhas |
| Gold | Soma da Gold = soma da Silver *(em construção)* |

---

## 9. Segurança da chave de API

- A chave fica num **secret do Unity Catalog** (`<catalogo>.credenciais.chave_api`). O código recebe só o **nome**
  do schema e da key, por parâmetro.
- O Databricks mostra `[REDACTED]` quando um valor de secret aparece numa saída. Isso **não é proteção completa**:
  imprimir a chave caractere a caractere, por exemplo, contorna a máscara. Por isso o código nunca imprime o valor.
- `.gitignore` desde o primeiro commit (`.env`, `*.secret`, `.databricks/` e outros).
- Antes de cada push, o histórico é varrido com `git log -p` / `git grep`. Uma chave que entra num commit continua no
  histórico mesmo depois de apagada; nesse caso, a única saída é revogá-la e gerar outra.

---

## 10. Como executar

**Pré-requisitos:** workspace Databricks com Unity Catalog e serverless (o Free Edition atende), uma chave da API
(cadastro gratuito no [Portal da Transparência](https://api.portaldatransparencia.gov.br/)) e a
[Databricks CLI](https://docs.databricks.com/dev-tools/cli/).

**1. Guardar a chave sem expô-la.** Pela interface: *Catalog* > `<catalogo>` > `credenciais` > **Create** >
**Secret**, com o nome `chave_api`, colando a chave só nesse campo. Nunca coloque a chave em notebook, arquivo ou
commit.

**2. Rodar os notebooks** (enquanto o job no bundle não fica pronto), no Git folder do workspace:

| Notebook | Parâmetro | Padrão | Efeito |
|---|---|---|---|
| `01_bronze` | `catalogo` | `emendas_dev` | Catálogo de destino |
| | `ano` | `2024` | Ano extraído (a fatia) |
| | `extrair` | `sim` | `nao` pula a API e só recarrega a landing (plano B) |
| | `segredo_schema` | `credenciais` | Schema do secret |
| | `segredo_chave` | `chave_api` | Nome do secret |
| `02_silver` | `catalogo` | `emendas_dev` | Catálogo |
| | `ano` | `2024` | Ano processado |

**3. Pelo bundle** *(em construção)*:

```bash
databricks bundle validate -t dev --profile <seu-perfil>
databricks bundle deploy   -t dev --profile <seu-perfil>
databricks bundle run pipeline_emendas -t dev --profile <seu-perfil>
```

---

## 11. Limitações conhecidas

- **A Silver guarda só o estado atual.** O histórico de mudanças existe nas fotos da Bronze, mas não está modelado
  na Silver (SCD Tipo 2 está no roadmap).
- **A estabilidade da chave ainda não foi medida entre duas fotos.** A regra 4 protege contra sumiços em massa
  enquanto isso.
- **Extração lenta por desenho:** ~1 s por página (rate limit), cerca de 8 minutos por ano.
- **Locais genéricos:** "Nacional" e "MÚLTIPLO" são cerca de metade dos locais de gasto, o que limita análises
  geográficas.

---

## 12. Roadmap

- [ ] Gold com ≥ 2 tabelas e soma conferida contra a Silver
- [ ] Job no bundle com catálogo por target (`dev` → `emendas_dev`, `prod` → `emendas`) e parâmetros vindos de `${var.*}`
- [ ] CI com `databricks bundle validate --strict` em pull request
- [ ] Agendamento pausado em `dev`; `permissions`/`run_as` em `prod`
- [ ] Exploração do Change Data Feed e SCD Tipo 2 na Silver

---

## 13. Estrutura do repositório

```
.
├── src/
│   ├── 01_bronze.py      # API → landing (Volume) → Bronze, parametrizado por ano
│   └── 02_silver.py      # Bronze → Silver (contrato + DQ + MERGE)
├── .gitignore
└── README.md

# em construção:
# databricks.yml, resources/pipeline_emendas.job.yml, src/03_gold.sql
```
