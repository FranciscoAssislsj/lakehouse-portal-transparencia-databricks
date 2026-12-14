# Lakehouse Portal da Transparência - Databricks

**Pipeline de ponta a ponta no Databricks que extrai as emendas parlamentares da API autenticada do Portal da
Transparência (CGU), em arquitetura medalhão sobre Delta Lake e Unity Catalog, com qualidade de dados bloqueante e
a chave de API guardada em secret, nunca no código.**

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?logo=delta&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139?logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Asset Bundles](https://img.shields.io/badge/Asset_Bundles-FF3621?logo=databricks&logoColor=white)

[Pergunta e resposta](#1-pergunta-e-resposta) · [Decisões](#2-decisões) · [Evidências](#3-evidências) ·
[Arquitetura](#4-arquitetura) · [Como executar](#5-como-executar) · [Limitações e roadmap](#6-limitações-e-roadmap)

---

## 1. Pergunta e resposta

> **Quanto do valor empenhado em emendas parlamentares foi de fato pago, por área de governo (função) e por ano?**

O dinheiro de uma emenda passa por três etapas: é **empenhado** (reservado), **liquidado** (entrega conferida) e **pago**.
Muitas vezes o pagamento só sai nos anos seguintes, como **restos a pagar**, por isso uma emenda de 2024 ainda muda em 2026.

| Ano da emenda | Empenhado | Pago até agora | % pago no total | % pago no próprio ano |
|---|---|---|---|---|
| 2024 | R$ 44,8 bi | R$ 40,5 bi | **90,3%** | 70,1% |
| 2025 | R$ 47,1 bi | R$ 38,4 bi | **81,5%** | 67,0% |
| 2026 (parcial) | R$ 43,5 bi | R$ 30,7 bi | **70,6%** | 70,6% |

- **A queda entre os anos não prova que se paga menos:** 2024 teve mais tempo para quitar os restos. No próprio ano, os três
  pagam proporções parecidas.
- **A diferença está entre as áreas.** Em 2024: Saúde 97,9% pago no total, Educação 81,3%, Urbanismo 68,8%, Desporto e
  lazer 64,2%. "Encargos especiais" (100%) são quase só transferências especiais, repassadas direto a estados e municípios.
- **O tipo da emenda pesa:** em 2024, as transferências especiais foram 100% pagas no próprio ano, contra 49,2% das de bancada.

Dados extraídos em 14/12/2026. Fonte: endpoint `/api-de-dados/emendas`, anos 2024 a 2026 (19.464 linhas).

---

## 2. Decisões

Sempre que possível, a decisão saiu do dado real ou de um teste, e não de uma suposição.

| Decisão | Por quê |
|---|---|
| **Grão = emenda × local de gasto**, chave `(codigo_emenda, localidade_gasto)` | Em 2024 há 6.990 linhas e só 6.986 códigos: 4 emendas aparecem em 2 locais. O par é único nos três anos |
| **Extrair só quando o Portal publica** (`extrair = auto`) | A API não filtra por data de alteração, e uma extração completa custa ~1.300 chamadas. Um `HEAD` no arquivo do Portal lê a data de publicação sem baixar nada |
| **Todos os anos ficam atualizados** | Um pagamento feito hoje pode mudar uma emenda de 2024 (restos a pagar) |
| **Versão = hora da ingestão** (`_ingested_at`) | A API não tem campo de "última atualização" |
| **`MERGE` só atualiza se algum campo mudou** (`IS DISTINCT FROM`) | Sem isso, toda foto nova regravava 13.300 linhas sem mudança real. Com a condição, uma foto igual atualiza 0 |
| **`WHEN NOT MATCHED BY SOURCE AND t.ano = <ano> THEN DELETE`** | Se uma emenda some ou muda de local na fonte, a Silver não pode contá-la duas vezes; o filtro protege os outros anos |
| **Bronze guarda só a última foto de cada ano** | O objetivo é o dado atual; guardar toda extração seria backup, caro com muitas fontes. As mudanças ficam no Change Data Feed da Silver |
| **Resposta principal = pago no total** (no ano + restos) | Só o pago no ano faria a Educação de 2024 parecer 18% paga, quando já são 81% |
| **Gold recalculada inteira**, com tipo e `COMMENT` em cada coluna | São 86 linhas derivadas da Silver; recalcular não deixa total antigo para trás, e o significado de cada número fica no catálogo |
| **Execução fora de ordem é marcada, não removida** | É dado oficial; tirar esconderia dinheiro real |
| **Chave da API num secret do Unity Catalog** | O código recebe só o nome do secret, por parâmetro; o histórico do Git foi varrido antes de cada push |
| **Catálogo por ambiente** (`emendas_dev` / `emendas`) | Nenhum nome fixo no código: o mesmo notebook serve `dev` e `prod` |

---

## 3. Evidências

**Cada camada é conferida com a anterior, e a task falha se não bater** (`assert` em Python, `assert_true` na Gold).
Resultado da carga de 14/12/2026:

| Ano | API = landing = Bronze = Silver | Pago total: Silver = Gold | 2º `MERGE` |
|---|---|---|---|
| 2024 | 6.990 linhas | R$ 40.486.586.470,00 | 0 linhas |
| 2025 | 6.310 linhas | R$ 38.354.549.080,17 | 0 linhas |
| 2026 | 6.164 linhas | R$ 30.747.457.057,49 | 0 linhas |

**Regras de qualidade**, tiradas do perfil da Bronze, cada uma com destino decidido:

| # | Regra | Violações | Destino |
|---|---|---|---|
| 1 | Chave `(codigo_emenda, localidade_gasto)` única na foto | 0 | **Falhar** a task |
| 2 | Todo valor em texto (`"14.588.000,00"`) converte para número | 0 | **Falhar** a task |
| 3 | pago ≤ liquidado ≤ empenhado | 2024: 5 · 2025: 0 · 2026: 3 | **Marcar** em `alerta_execucao` |
| 4 | O `MERGE` não pode apagar mais de 5% das linhas do ano | 2026: 25 de 6.028 (0,4%) | **Falhar** antes de apagar |

**Idempotência:** uma 2ª execução da Bronze ingere 0 linhas (Auto Loader com checkpoint por ano), e o 2º `MERGE` afeta 0.
Com `extrair = auto` e nada novo no Portal, o job inteiro roda sem nenhuma chamada à API.

**Atualização real observada (14/12/2026):** o Portal publicou em 11/12, o `auto` extraiu os 3 anos, e o 1º `MERGE`
mudou só o que a fonte mudou:

| Ano | Atualizadas | Inseridas | Apagadas |
|---|---|---|---|
| 2024 | 100 de 6.990 | 0 | 0 |
| 2025 | 265 de 6.310 | 0 | 0 |
| 2026 | 1.743 de 6.028 | 161 | 25 |

Emendas de 2024 ainda mudam (restos a pagar), o que confirma a decisão de manter todos os anos atualizados.

**Job com as 7 tasks verdes** (10/12/2026):

![Grafo do job com as 7 tasks concluídas: três da Bronze, três da Silver e a gold](docs/job/execucao_verde.png)

---

## 4. Arquitetura

```mermaid
flowchart LR
    ARQ[Arquivo de emendas do Portal<br/>só o cabeçalho Last-Modified]
    API[API Portal da Transparência<br/>header chave-api-dados]
    SEC{{Secret no Unity Catalog}}

    subgraph Bronze["Bronze · dado bruto"]
        L[/Volume landing<br/>1 JSON por página/]
        B[(emendas_raw<br/>última foto de cada ano)]
    end

    subgraph Silver["Silver · dado confiável"]
        S[(emendas<br/>CDF ligado)]
    end

    subgraph Gold["Gold · dado de negócio"]
        G1[(execucao_por_funcao)]
        G2[(execucao_por_tipo_emenda)]
    end

    ARQ -.->|publicou dado novo?| API
    SEC -.->|dbutils.secrets.get| API
    API -->|requests + retry<br/>conferência antes de gravar| L
    L -->|Auto Loader<br/>availableNow| B
    B -->|regras de DQ + MERGE<br/>só do que mudou| S
    S -->|Spark SQL<br/>CREATE OR REPLACE| G1
    S --> G2
```

| Camada | Notebook | O que faz |
|---|---|---|
| **Bronze** | [01_bronze.py](src/01_bronze.py) | API → landing (1 JSON por página, conferido antes de gravar) → `emendas_raw` com Auto Loader |
| **Silver** | [02_silver.py](src/02_silver.py) | Contrato explícito, conversão de tipos, regras de DQ, `MERGE` por ano, Change Data Feed |
| **Gold** | [03_gold.sql](src/03_gold.sql) | Duas tabelas 100% SQL e conferência da soma contra a Silver |

O job [`pipeline_emendas`](resources/pipeline_emendas.job.yml) roda os 3 anos em sequência (Bronze e Silver de cada ano) e
termina na Gold. Agenda diária às 9h, pausada em `dev`.

**Mais detalhes** em [docs/arquitetura.md](docs/arquitetura.md): guia dos notebooks, cada camada, orquestração, modelo de
dados, segurança da chave e o relatório opcional no Power BI.

---

## 5. Como executar

Precisa de um workspace Databricks (a Free Edition serve), da [chave da API](https://portaldatransparencia.gov.br/api-de-dados/cadastrar-email)
e da Databricks CLI.

```bash
git clone https://github.com/FranciscoAssislsj/lakehouse-portal-transparencia-databricks.git
cd lakehouse-portal-transparencia-databricks
databricks auth login --host https://SEU-WORKSPACE.cloud.databricks.com --profile emendas

# antes da 1ª execução: criar o secret emendas_dev.credenciais.chave_api pela UI (Catalog > Create > Secret)

databricks bundle validate --strict -t dev --profile emendas
databricks bundle deploy -t dev --profile emendas
databricks bundle run pipeline_emendas -t dev --profile emendas   # 1ª carga: ~35 min
```

O passo a passo completo, com instalação, criação do secret sem expor a chave, parâmetros e o que fazer se algo der errado,
está em [docs/execucao.md](docs/execucao.md).

---

## 6. Limitações e roadmap

- **A extração de um ano é sempre completa:** a API não filtra por data de alteração. Em escala maior, o caminho é o arquivo
  completo do Portal (um download no lugar de ~1.300 chamadas).
- **A data do arquivo é um indício, não uma garantia:** em 14/12 arquivo e API mudaram juntos, mas isso foi visto uma vez só;
  a extração obrigatória a cada 7 dias limita o risco.
- **Sem histórico de extrações:** responde quanto foi pago até agora, não quanto estava pago numa data passada.
- **Anos não são diretamente comparáveis** no % pago total: os mais antigos tiveram mais tempo para pagar.
- **`prod` está configurado, mas não implantado:** precisa do secret no catálogo `emendas`.

Lista completa em [docs/arquitetura.md](docs/arquitetura.md#limitações-conhecidas-lista-completa).

Próximos passos: CI com `bundle validate --strict` em pull request · `permissions` e `run_as` em `prod` · mais anos (o ano já
é parâmetro) · SCD Tipo 2 na Silver a partir do CDF · atualização automática do Power BI.

---

## 7. Estrutura do repositório

```
.
├── databricks.yml                    # bundle: variáveis e targets dev/prod
├── resources/pipeline_emendas.job.yml # job: 7 tasks, dependências, parâmetros, agendamento
├── src/
│   ├── 01_bronze.py                  # API → landing (Volume) → Bronze, parametrizado por ano
│   ├── 02_silver.py                  # Bronze → Silver (contrato + DQ + MERGE)
│   └── 03_gold.sql                   # Silver → Gold (2 tabelas + conferências)
├── powerbi/                          # relatório opcional (projeto .pbip em texto)
└── docs/
    ├── arquitetura.md                # camadas, modelo de dados, segurança, Power BI
    ├── execucao.md                   # passo a passo completo
    └── job/  powerbi/                # imagens
```
