# Lakehouse Portal da Transparência - Databricks

**Pipeline de dados de ponta a ponta no Databricks que extrai as emendas parlamentares da API autenticada do Portal da
Transparência (CGU), em arquitetura medalhão sobre Delta Lake e Unity Catalog, com qualidade de dados bloqueante e
a chave de API guardada em secret, nunca no código.**

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Apache Spark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD4?logo=delta&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-1B3139?logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Asset Bundles](https://img.shields.io/badge/Asset_Bundles-FF3621?logo=databricks&logoColor=white)

**Quer rodar o projeto?** Vá direto para o [passo a passo](#9-passo-a-passo---como-executar).

---

## Sumário

- [Arquitetura](#arquitetura)
- [Resultados](#resultados)
- [1. Contexto e pergunta de negócio](#1-contexto-e-pergunta-de-negócio)
- [2. Escopo](#2-escopo)
- [3. Stack](#3-stack)
- [4. Camadas em detalhe e guia dos notebooks](#4-camadas-em-detalhe-e-guia-dos-notebooks)
- [5. Decisões de engenharia](#5-decisões-de-engenharia)
- [6. Modelo de dados](#6-modelo-de-dados)
- [7. Qualidade de dados](#7-qualidade-de-dados)
- [8. Segurança da chave de API](#8-segurança-da-chave-de-api)
- [9. Passo a passo - Como executar](#9-passo-a-passo---como-executar)
- [10. Limitações conhecidas](#10-limitações-conhecidas)
- [11. Roadmap](#11-roadmap)
- [12. Estrutura do repositório](#12-estrutura-do-repositório)

---

## Arquitetura

O dado sai da API, passa por três camadas e chega à Gold pronto para responder à pergunta de negócio:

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

Tudo fica num catálogo do **Unity Catalog** definido por ambiente (`emendas_dev` no desenvolvimento), com os schemas
`bronze`, `silver` e `gold`. Arquivos brutos e checkpoints ficam em **Volumes** (`bronze.landing` e
`bronze.checkpoints`).

| Camada | Responsabilidade | Estratégia de escrita | Técnica principal |
|---|---|---|---|
| **Bronze** | Guardar a última extração de cada ano exatamente como veio | Append da foto nova e limpeza da anterior, depois de conferir | Auto Loader, `trigger(availableNow)`, um checkpoint por ano |
| **Silver** | Retrato atual: uma linha por emenda × local, valores numéricos | Atualiza só o que mudou, insere e exclui, por ano | Contrato explícito, regras de DQ, `row_number`, `MERGE`, Change Data Feed |
| **Gold** | Respostas à pergunta de negócio | Recomputação total | Spark SQL, `CREATE OR REPLACE` |

---

## Resultados

**Quanto do empenhado em emendas foi pago?** Dados extraídos em 09 e 10/12/2026:

| Ano da emenda | Empenhado | Pago até agora | % pago no total | % pago no próprio ano |
|---|---|---|---|---|
| 2024 | R$ 44,8 bi | R$ 40,5 bi | **90,3%** | 70,1% |
| 2025 | R$ 47,1 bi | R$ 38,3 bi | **81,4%** | 67,0% |
| 2026 (parcial) | R$ 42,2 bi | R$ 29,6 bi | **70,2%** | 70,2% |

A queda entre os anos **não prova que o governo está pagando menos**: 2024 teve mais tempo para quitar os restos a
pagar, e 2026 ainda está em andamento. No próprio ano, os três pagam proporções parecidas.

A diferença aparece entre as áreas. Em 2024, entre as que tiveram mais de R$ 1 bilhão empenhado:

| Área (função) | Empenhado | % pago no próprio ano | % pago no total |
|---|---|---|---|
| Encargos especiais | R$ 7,9 bi | 99,5% | 100,0% |
| Saúde | R$ 23,9 bi | 87,3% | 97,9% |
| Educação | R$ 1,5 bi | 18,1% | 81,2% |
| Múltiplo (mais de uma área) | R$ 2,8 bi | 27,6% | 77,2% |
| Urbanismo | R$ 1,7 bi | 10,8% | 68,2% |
| Desporto e lazer | R$ 1,3 bi | 2,7% | 63,5% |

**"Encargos especiais" não é uma área de serviço:** nos três anos somados, 97,6% do valor são transferências especiais,
repassadas direto a estados e municípios. Por isso o percentual pago é tão alto, mas ele não mostra em que o dinheiro foi
usado.

O tipo da emenda também pesa: em 2024, as transferências especiais foram 100% pagas no próprio ano, contra 49,2% das
emendas de bancada.

**O pipeline em números:** 3 anos, 19.328 linhas na Silver, 7 tasks no job, e os totais de registros, empenhado e pago
iguais na Silver e nas duas tabelas Gold.

---

## 1. Contexto e pergunta de negócio

Emendas parlamentares são a parte do orçamento federal que deputados, senadores, bancadas e comissões direcionam.
O dinheiro passa por três etapas: é **empenhado** (reservado), **liquidado** (entrega conferida) e **pago**. O que
é empenhado nem sempre chega a ser pago, e muitas vezes é pago só nos anos seguintes, como **restos a pagar**. Por isso
uma emenda de 2024 ainda pode mudar em 2026.

> **Quanto do valor empenhado em emendas parlamentares foi de fato pago, por área de governo (função) e por ano?**

O objetivo é entregar uma base analítica que seja:

- **confiável**: a extração é conferida com a API, cada camada é conferida com a anterior, e a task falha se não bater;
- **idempotente**: reprocessar não duplica nem altera dado;
- **segura**: a chave da API nunca aparece em código, configuração, saída ou histórico do Git;
- **parametrizada**: um ano novo é um parâmetro, não um notebook copiado; o catálogo muda por ambiente.

## 2. Escopo

| Item | Definição |
|---|---|
| Fonte | [API de dados do Portal da Transparência](https://api.portaldatransparencia.gov.br/) (CGU), endpoint `/api-de-dados/emendas` |
| Autenticação | Chave gratuita no header `chave-api-dados` |
| Fatia | Ano da emenda (widget `ano`): 2024, 2025 e 2026 |
| Volume | 19.328 registros (2024: 6.990; 2025: 6.310; 2026: 6.028), 15 por página |
| Grão final | Uma linha por **emenda × local de gasto**, no retrato mais recente |
| Fora do escopo | Histórico das extrações (o pipeline entrega o dado atual) e SCD Tipo 2 |

---

## 3. Stack

| Categoria | Tecnologias |
|---|---|
| Plataforma | Databricks Free Edition, compute **serverless** (environment version 6) |
| Governança | Unity Catalog: catálogo, schemas, Volumes, Secrets, comentários, chave primária informativa |
| Processamento | PySpark, Spark SQL, Structured Streaming |
| Armazenamento | Delta Lake: `MERGE`, Change Data Feed, `DESCRIBE HISTORY` |
| Ingestão | Python `requests` (extração) e Auto Loader (carga) |
| Orquestração e IaC | Lakeflow Jobs e Databricks Asset Bundles (targets `dev` e `prod`) |
| Visualização (extra) | Power BI Desktop, projeto em texto (`.pbip`) com os dados importados da Gold |
| Versionamento | Git e GitHub, fluxo `develop` → `main` via pull request |

---

## 4. Camadas em detalhe e guia dos notebooks

Esta seção é um resumo. **A explicação técnica completa está nos notebooks:** antes de cada trecho de código, um texto conta o
que ele faz e por que foi feito assim.

| Se você quer entender... | Abra | Seção do notebook |
|---|---|---|
| Como a API é chamada, com chave, limite e novas tentativas | [01_bronze.py](src/01_bronze.py) | 3 |
| Como o pipeline decide se vale a pena extrair | [01_bronze.py](src/01_bronze.py) | 4.1 |
| O que é conferido antes e depois de gravar os arquivos | [01_bronze.py](src/01_bronze.py) | 4.2 e 4.3 |
| Como o Auto Loader carrega só os arquivos novos | [01_bronze.py](src/01_bronze.py) | 5 |
| As colunas e os tipos da Silver (contrato) | [02_silver.py](src/02_silver.py) | 2 |
| As regras de qualidade e o destino de cada uma | [02_silver.py](src/02_silver.py) | 5 |
| Como o `MERGE` atualiza só o que mudou | [02_silver.py](src/02_silver.py) | 7 |
| O que mudou na última execução, com o valor antigo e o novo | [02_silver.py](src/02_silver.py) | 9 |
| Como os percentuais da Gold são calculados | [03_gold.sql](src/03_gold.sql) | 2 |
| Como a Gold é conferida com a Silver | [03_gold.sql](src/03_gold.sql) | 4 |

No GitHub, os notebooks aparecem como código com comentários. Para ver os textos formatados e os resultados, abra a execução do
job no Databricks (**Jobs & Pipelines** > `pipeline_emendas` > **Runs**) e clique em uma task.

### 4.1 Extração: API → landing ([src/01_bronze.py](src/01_bronze.py))

- **Pergunta antes de extrair** (`extrair = auto`): uma chamada `HEAD` lê a data de publicação (`Last-Modified`) do
  arquivo de emendas do Portal, sem baixá-lo. A API só é chamada se o arquivo for mais novo que a última carga do ano.
  Também extrai na primeira carga, quando a última tem 7 dias ou mais e quando não dá para ler a data.
- A chave é lida do secret com `dbutils.secrets.get` e enviada no header `chave-api-dados`.
- `chamar()` repete só quando vale a pena: **429** e **5xx**, com espera de 1, 2, 4, 8 s (`2**i`). Outros 4xx
  (chave ou URL erradas) falham na hora. Há uma pausa de 0,7 s entre chamadas para respeitar o limite de
  ~90 requisições por minuto.
- A API **não informa o total**: o notebook pede página por página até vir uma vazia.
- Tudo fica em memória e **só é gravado depois de conferido**: pelo menos 1 registro, nenhuma página incompleta no
  meio e nenhum registro de outro ano. Depois de gravar, os arquivos são relidos e a contagem precisa bater com a API.
- Caminho determinístico: `landing/emendas/ano=AAAA/extracao=AAAA-MM-DD/pagina_NNNN.json`. Cada dia de extração é
  uma "foto" completa do ano; rodar duas vezes no mesmo dia regrava a mesma pasta.

### 4.2 Bronze: landing → Delta ([src/01_bronze.py](src/01_bronze.py))

O Auto Loader lê só a pasta do ano, com `trigger(availableNow=True)`: processa o que é novo e para. Uma tabela
(`emendas_raw`) recebe todos os anos, com **um checkpoint por ano**, o que permite reprocessar um ano sozinho. A pasta
`extracao=` vira coluna, e cada linha ganha `_ingested_at` e `_source_file`. A segunda execução ingere **0 linhas**.

Depois das conferências, o notebook apaga as fotos anteriores **daquele ano** na Bronze e na landing, e confere de novo.
Se alguma conferência falhar, a task para antes da limpeza e nada é apagado.

### 4.3 Silver: Bronze → retrato atual ([src/02_silver.py](src/02_silver.py))

1. Cria a tabela com **schema explícito** (contrato) antes de qualquer dado.
2. Lê só a **última foto** do ano (`extracao` mais recente).
3. Converte os valores, que chegam como texto (`"14.588.000,00"`), para `DECIMAL(18,2)`.
4. Aplica as [regras de qualidade](#7-qualidade-de-dados).
5. Faz o `MERGE` por chave, **só no ano processado**: atualiza a linha se a foto for mais nova **e** algum campo for
   diferente, insere o que é novo e apaga o que sumiu da foto. Roda o `MERGE` uma segunda vez para provar que ele
   afeta **0 linhas**.

### 4.4 Gold: Silver → respostas ([src/03_gold.sql](src/03_gold.sql))

Duas tabelas 100% SQL, com `CREATE OR REPLACE TABLE ... COMMENT`: `execucao_por_funcao` (responde à pergunta de negócio) e
`execucao_por_tipo_emenda` (o mesmo dinheiro, por tipo de emenda). Os percentuais são calculados **sobre os totais**, não
pela média das emendas. No fim, `assert_true` falha a task se a soma de alguma tabela não for igual à da Silver.

### 4.5 Orquestração ([resources/pipeline_emendas.job.yml](resources/pipeline_emendas.job.yml))

```mermaid
flowchart LR
    B24[bronze_2024] --> B25[bronze_2025] --> B26[bronze_2026]
    B24 --> S24[silver_2024]
    B25 --> S25[silver_2025]
    B26 --> S26[silver_2026]
    S24 --> S25 --> S26 --> G[gold]
```

- **Um notebook por camada:** as 6 tasks de Bronze e Silver usam 2 notebooks, e só o parâmetro `ano` muda.
- **Um ano por vez:** três extrações juntas passariam do limite de chamadas da API, e três `MERGE` juntos na mesma
  tabela poderiam conflitar.
- **Uma falha interrompe o que vem depois:** a Gold nunca é recalculada com um ano faltando. Silver e Gold continuam com
  os últimos dados bons, e o *Repair run* retoma de onde parou.
- `max_concurrent_runs: 1`: uma segunda execução espera a primeira terminar.
- **Agendamento:** todo dia às 9h (Brasília), pausado em `dev` e ligado em `prod`.

Execução de 10/12/2026, com as 7 tasks verdes:

![Grafo do job com as 7 tasks concluídas: três da Bronze, três da Silver e a gold](docs/job/execucao_verde.png)

Os 7 minutos da `bronze_2024` incluem cerca de 5 de espera: outra execução ainda estava rodando, e `max_concurrent_runs: 1`
segura a seguinte.

### 4.6 Extra opcional: relatório no Power BI ([powerbi/](powerbi/))

O pipeline termina na Gold. O relatório é um extra, fora do job, para mostrar os dados de forma visual
([como abrir](#passo-8--abrir-o-relatório-no-power-bi-opcional)). Ele lê só as duas tabelas Gold e tem duas páginas, aqui com os
três anos somados:

![Visão geral do relatório: 80,8% dos R$ 134,1 bilhões reservados já foram pagos, com o percentual por área e por ano](docs/powerbi/visao_geral.png)

![Detalhe por área: tabela com as 27 áreas, valores reservados e pagos, e o resumo por tipo de emenda](docs/powerbi/dinheiro_por_area.png)

- **Linguagem simples:** o relatório usa "reservado" no lugar de "empenhado", para quem não conhece o termo.
- **Percentuais recalculados:** cada medida divide o total pago pelo total empenhado do que está filtrado. Somar ou tirar a
  média dos percentuais prontos da Gold daria um número errado.
- **Um filtro para as duas tabelas:** a tabela `anos` liga as duas Gold, então escolher um ano vale para a página inteira.
- **Atualização manual:** os dados são importados e ficam guardados no relatório. Depois de uma execução do pipeline, abra o
  arquivo e clique em **Refresh** (Atualizar) para trazer a Gold mais recente.

---

## 5. Decisões de engenharia

Sempre que possível, a decisão saiu do dado real ou de um teste, e não de uma suposição.

| Decisão | Por quê |
|---|---|
| **Grão = emenda × local de gasto**, chave `(codigo_emenda, localidade_gasto)` | Em 2024 há 6.990 linhas e só 6.986 códigos: 4 emendas aparecem em 2 locais. O par é único nos três anos |
| **Todos os anos ficam atualizados**, não só o atual | Um pagamento feito hoje pode mudar uma emenda de 2024 (restos a pagar) |
| **Extrair só quando o Portal publica** | A API não filtra por data de alteração nem diz o que mudou, e uma extração completa custa ~1.300 chamadas. A data do arquivo do Portal evita as que seriam à toa |
| **Versão = hora da ingestão** (`_ingested_at`) | A API não tem campo de "última atualização" |
| **`UPDATE` só se algum campo mudou** (`IS DISTINCT FROM`) | Só com a versão, toda foto nova regravava o ano inteiro: 13.300 linhas atualizadas sem nenhuma mudança real. Com a condição, uma foto igual atualiza 0 |
| **Só a última foto de cada ano na Bronze** | O objetivo é o dado atual; guardar todas as extrações seria um backup, caro com muitas fontes. O que mudou continua visível no Change Data Feed da Silver (SCD Tipo 1) |
| **Silver lê só a última foto** | Cada foto é completa: a mais recente já tem o estado atual de todas as emendas do ano |
| `WHEN NOT MATCHED BY SOURCE AND t.ano = <ano> THEN DELETE` | Se uma emenda some ou muda de local na fonte, a Silver não pode contá-la duas vezes; o filtro de ano protege os outros anos |
| Valores em `DECIMAL(18,2)` | Dinheiro com centavos exatos; `double` arredonda |
| Linhas com execução fora de ordem ficam na Silver, marcadas | É dado oficial; tirar esconderia dinheiro real |
| **Resposta principal = pago no total**, com o pago no ano como apoio | Só o pago no ano faria a Educação de 2024 parecer 18% paga, quando já são 81% |
| Gold recalculada inteira | São 86 linhas derivadas da Silver: recalcular é rápido e não deixa total antigo para trás |
| Change Data Feed ligado na criação | Ele só registra mudanças a partir de quando é ligado |
| Power BI com dados importados (Import) | São 86 linhas: o relatório abre rápido e não liga o SQL Warehouse a cada clique. Em troca, só mostra dado novo depois de atualizar |
| Catálogo como parâmetro | Nenhum nome de catálogo fixo no código; `dev` e `prod` ficam isolados também nos dados |

---

## 6. Modelo de dados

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
| `extracao` | DATE | Dia da foto em que a linha entrou ou mudou pela última vez |
| `_ingested_at` | TIMESTAMP | Quando essa versão da linha entrou na Bronze (UTC); versão usada no `MERGE` |

### Gold · `<catalogo>.gold.*`

| Tabela | Uma linha por | Linhas |
|---|---|---|
| `execucao_por_funcao` | ano × função | 74 |
| `execucao_por_tipo_emenda` | ano × tipo de emenda | 12 |

As duas têm as mesmas medidas:

| Coluna | Descrição |
|---|---|
| `registros` | Linhas da Silver (emenda × local) |
| `valor_empenhado` | R$ reservado |
| `valor_pago_no_ano` | R$ pago no próprio ano da emenda |
| `valor_resto_pago` | R$ pago depois, como restos a pagar |
| `valor_pago_total` | Soma dos dois anteriores |
| `pct_pago_no_ano` | Pago no ano ÷ empenhado: mostra a rapidez |
| `pct_pago_total` | Pago no total ÷ empenhado: **a resposta principal** |
| `pct_do_empenhado_no_ano` | Peso da linha no total empenhado do ano |
| `registros_com_alerta` | Linhas marcadas pela regra 3 |

---

## 7. Qualidade de dados

As regras 1 a 3 vieram do perfil da Bronze, e a 4 é uma trava preventiva. Cada uma tem um destino decidido. Contagens sobre
2024, 2025 e 2026:

| # | Regra | Violações | Destino |
|---|---|---|---|
| 1 | Chave `(codigo_emenda, localidade_gasto)` única na foto | 0 | **Falhar** a task |
| 2 | Todo valor em texto converte para número | 0 | **Falhar** a task |
| 3 | pago ≤ liquidado ≤ empenhado | 2024: 5 · 2025: 0 · 2026: 1 | **Marcar** em `alerta_execucao` |
| 4 | O `MERGE` não pode apagar mais de 5% das linhas do ano | 0 | **Falhar** antes de apagar |

Conferências de reconciliação, todas bloqueantes (`assert` nos notebooks Python, `assert_true` na Gold):

| Ponto | Conferência |
|---|---|
| Extração | Registros recebidos = registros gravados na landing |
| Bronze | Linhas do ano na Bronze = linhas do ano na landing, antes e depois da limpeza |
| Silver | Linhas e soma de `valor_pago` na Silver = última foto da Bronze; 2º `MERGE` = 0 linhas |
| Gold | Registros, empenhado e pago total de cada tabela = Silver, ano a ano |

Resultado da última carga de cada ano (extrações de 09 e 10/12/2026):

| Ano | API = landing = Bronze = Silver | Pago total: Silver = Gold | 2º `MERGE` |
|---|---|---|---|
| 2024 | 6.990 | R$ 40.460.565.466,58 | 0 linhas |
| 2025 | 6.310 | R$ 38.305.588.185,30 | 0 linhas |
| 2026 | 6.028 | R$ 29.626.174.941,90 | 0 linhas |

---

## 8. Segurança da chave de API

- A chave fica num **secret do Unity Catalog** (`<catalogo>.credenciais.chave_api`). O código recebe só o **nome**
  do schema e da key, por parâmetro.
- O Databricks mostra `[REDACTED]` quando um valor de secret aparece numa saída. Isso **não é proteção completa**:
  imprimir a chave caractere a caractere, por exemplo, contorna a máscara. Por isso o código nunca imprime o valor.
- `.gitignore` desde o primeiro commit (`.env`, `*.secret`, `.databricks/` e outros).
- Antes de cada push, o histórico é varrido com `git log -p` / `git grep`. Uma chave que entra num commit continua no
  histórico mesmo depois de apagada; nesse caso, a única saída é revogá-la e gerar outra.

---

## 9. Passo a passo - Como executar

Do zero ao resultado, em Windows, macOS ou Linux. O processamento acontece todo no Databricks: no seu computador ficam só o
Git e a Databricks CLI. Reserve cerca de uma hora, a maior parte de espera pela primeira carga.

| Passo | O que você faz | Onde |
|---|---|---|
| 1 | Cria a conta no Databricks | Navegador |
| 2 | Pede a chave da API | Navegador |
| 3 | Instala o Git e a Databricks CLI | Terminal |
| 4 | Baixa o projeto e entra no workspace | Terminal |
| 5 | Guarda a chave no Databricks | Databricks |
| 6 | Publica e roda o pipeline | Terminal |
| 7 | Vê o resultado | Databricks |
| 8 | Abre o relatório (opcional) | Power BI |

### Passo 1 · Criar a conta no Databricks

1. Crie uma conta gratuita em [databricks.com/learn/free-edition](https://www.databricks.com/learn/free-edition). Se já
   tem um workspace com Unity Catalog e serverless, use o seu.
2. Entre no workspace e copie o começo do endereço no navegador, até `.com`. Exemplo:
   `https://dbc-1234abcd-56ef.cloud.databricks.com`. Ele será usado no passo 4.

### Passo 2 · Criar a chave da API

1. Abra o [cadastro da API do Portal da Transparência](https://portaldatransparencia.gov.br/api-de-dados/cadastrar-email).
2. Entre com a sua conta **gov.br** e siga as instruções da página, informando o seu e-mail.
3. A chave chega **por e-mail**. Ela é gratuita e pessoal.
4. Guarde a chave em um lugar seguro, como um gerenciador de senhas. **Nunca** a coloque em notebook, arquivo do projeto ou
   commit.

### Passo 3 · Instalar o Git e a Databricks CLI

Abra o terminal (no Windows, o **PowerShell**) e rode os comandos do seu sistema.

**Windows:**

```powershell
winget install --id Git.Git -e
winget install --id Databricks.DatabricksCLI -e
```

**macOS** (com [Homebrew](https://brew.sh)):

```bash
brew install git
brew install databricks/tap/databricks
```

**Linux** (Debian ou Ubuntu):

```bash
sudo apt install git curl
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sudo sh
```

**Feche e abra o terminal** e confira. Os dois comandos precisam mostrar uma versão (o projeto foi testado com a CLI 1.28.0):

```bash
git --version
databricks --version
```

### Passo 4 · Baixar o projeto e entrar no workspace

O primeiro comando baixa o projeto, e o segundo entra na pasta dele. **Fique nessa pasta até o fim do passo 6:**

```bash
git clone https://github.com/FranciscoAssislsj/lakehouse-portal-transparencia-databricks.git
cd lakehouse-portal-transparencia-databricks
```

Troque o endereço pelo seu (passo 1). O navegador abre para você entrar na conta. `emendas` é só o apelido que a CLI dá a
esse acesso, e os próximos comandos usam o mesmo nome:

```bash
databricks auth login --host https://SEU-WORKSPACE.cloud.databricks.com --profile emendas
```

Para conferir, este comando deve mostrar o seu usuário:

```bash
databricks current-user me --profile emendas
```

### Passo 5 · Guardar a chave no Databricks

O job cria quase toda a estrutura sozinho, mas a chave precisa existir **antes** da primeira execução.

1. No workspace, abra **SQL Editor** no menu lateral, cole os comandos abaixo e execute **os dois** (selecione tudo antes de
   clicar em **Run**):

   ```sql
   CREATE CATALOG IF NOT EXISTS emendas_dev;              -- o catálogo precisa existir antes do schema
   CREATE SCHEMA IF NOT EXISTS emendas_dev.credenciais;   -- onde a chave vai ficar
   ```

2. No menu lateral, abra **Catalog** > `emendas_dev` > `credenciais` > **Create** > **Secret**.
3. Em nome, escreva `chave_api`. Em valor, cole a chave do passo 2, sem espaços nem aspas. Clique em **Create**.

Para conferir, volte ao terminal e rode o comando abaixo. A resposta deve ter `emendas_dev.credenciais.chave_api` em
`full_name`. O valor da chave vem vazio, por segurança:

```bash
databricks secrets-uc list-secrets --catalog-name emendas_dev --schema-name credenciais --profile emendas
```

### Passo 6 · Publicar e rodar o pipeline

No terminal, ainda na pasta do projeto, rode um comando por vez:

```bash
databricks bundle validate --strict -t dev --profile emendas
databricks bundle deploy -t dev --profile emendas
databricks bundle run pipeline_emendas -t dev --profile emendas
```

| Comando | O que faz | O que deve aparecer |
|---|---|---|
| `validate` | Confere a configuração, sem criar nada | `Validation OK!` |
| `deploy` | Envia os notebooks e cria o job | `Resources: 1 created` ou outra mensagem de conclusão, sem erro |
| `run` | Roda as 7 tasks, da API à Gold | Um link para acompanhar e, no fim, `TERMINATED SUCCESS` |

A primeira execução baixa os três anos e leva cerca de 35 minutos. As seguintes, sem dado novo no Portal, levam de 5 a
10 minutos. Fechar o terminal não interrompe o job: ele continua no Databricks, em **Jobs & Pipelines**.

Em `dev`, o agendamento fica pausado: o pipeline só roda quando você manda.

### Passo 7 · Ver o resultado

O notebook da Gold já mostra a resposta à pergunta de negócio, sem precisar escrever nenhuma consulta:

1. No menu lateral, abra **Jobs & Pipelines** e clique em `[dev seu_usuario] pipeline_emendas`. Na aba **Runs**, abra a última
   execução.
2. Clique na task **gold**.
3. Vá até a **seção 2**: a tabela mostra, para cada ano e área, o empenhado, o pago e o `pct_pago_total`, que é a resposta
   principal. A **seção 3** mostra o mesmo por tipo de emenda.

Seus números podem ser um pouco diferentes dos que estão em [Resultados](#resultados), porque o Portal continua registrando
pagamentos.

Para entender como se chegou a esses números, siga o [guia dos notebooks](#4-camadas-em-detalhe-e-guia-dos-notebooks).

### Passo 8 · Abrir o relatório no Power BI (opcional)

Precisa do [Power BI Desktop](https://www.microsoft.com/power-platform/products/power-bi/desktop), que é gratuito e só existe
para Windows.

O relatório vem sem dados e precisa saber de onde ler. São duas informações: o **workspace** (o endereço do seu Databricks) e o
**SQL Warehouse** (a máquina que executa as consultas e entrega a Gold ao Power BI).

**No Databricks, copie os dois valores:**

1. No menu lateral, na seção **Lakehouse**, clique em **SQL Warehouses**.
2. Clique no nome do seu warehouse. Na Free Edition já existe um pronto, o **Serverless Starter Warehouse**.
3. Abra a aba **Connection details** e copie o **Server hostname** e o **HTTP path**.

**No Power BI, cole os valores:**

4. Abra `powerbi/emendas.pbip`. Se aparecer uma janela de conexão com `SEU-WORKSPACE`, clique em **Cancel**: esse é só o texto de
   exemplo.
5. Em **Home** (Página Inicial), clique na seta de **Transform data** (Transformar dados) > **Edit parameters** (Editar
   parâmetros), preencha e clique em **OK**:

   | Parâmetro | O que colar | Exemplo |
   |---|---|---|
   | `servidor` | **Server hostname**, sem `https://` | `dbc-1234abcd-56ef.cloud.databricks.com` |
   | `caminho_http` | **HTTP path** | `/sql/1.0/warehouses/1234567890abcdef` |
   | `catalogo` | Não precisa mudar | `emendas_dev` |

6. Se aparecer, clique em **Apply changes** (Aplicar alterações). Depois, clique em **Refresh** (Atualizar).
7. Quando pedir o acesso, escolha **OAuth (OIDC)** > **Sign in**, entre com a sua conta do Databricks e clique em **Connect**.

O warehouse liga sozinho quando o Power BI pede os dados, então a primeira atualização pode demorar um pouco mais.

Para conferir, escolha um ano no relatório e compare com a tabela da task **gold** (passo 7). Como referência, com os dados de
10/12/2026 e nenhum ano selecionado, a primeira página mostra 80,8% pago e R$ 134,1 bi reservados.

### Se algo der errado

| Sintoma | Causa provável | O que fazer |
|---|---|---|
| `databricks` ou `git` não é reconhecido | O terminal foi aberto antes da instalação | Feche e abra o terminal |
| `NOT_FOUND: Secret 'emendas_dev.credenciais.chave_api' does not exist` | A chave não foi criada ou está com outro nome | Refaça o passo 5 e confira com `list-secrets` |
| Uma task `bronze` falha com erro **401** | A chave está errada ou foi colada com espaço | Apague o secret e crie de novo com a chave certa |
| Uma task `bronze` desiste com **429** ou **5xx** | O limite da API foi atingido ou o Portal está instável | Espere alguns minutos e rode de novo |
| Uma task falha com `AssertionError` ou, na Gold, com uma mensagem que começa com `Gold:` | Uma conferência não bateu; a mensagem diz qual | Leia a mensagem: o pipeline parou de propósito, sem publicar dado errado |
| Power BI: `Host is not a valid domain name: SEU-WORKSPACE...` | Os parâmetros ainda têm o texto de exemplo | Clique em **Cancel** e preencha `servidor` e `caminho_http` (passo 8) |

Depois de corrigir, rode de novo o comando `run` ou, na página da execução, use **Repair run** para refazer só o que falhou.

### Opções

**Variáveis do bundle** ([databricks.yml](databricks.yml)), que viram parâmetros do job:

| Variável | Padrão | Efeito |
|---|---|---|
| `catalogo` | `emendas_dev` em `dev`, `emendas` em `prod` | Catálogo de bronze, silver e gold |
| `extrair` | `auto` | `auto`: só se o Portal publicou; `sim`: sempre; `nao`: só recarrega a landing |
| `segredo_schema` | `credenciais` | Schema do secret (só o nome) |
| `segredo_chave` | `chave_api` | Nome do secret (só o nome) |
| `agendamento` | `PAUSED` em `dev`, `UNPAUSED` em `prod` | Liga ou pausa a execução diária |

Para forçar a extração em uma execução:

```bash
databricks bundle run pipeline_emendas -t dev --profile emendas --params extrair=sim
```

Os notebooks também rodam sozinhos, no Git folder do workspace: `catalogo` e `ano` são widgets com valor padrão.

**Remover tudo:** o primeiro comando, no terminal, pede confirmação e apaga o job e os notebooks publicados. O segundo, no SQL
Editor, apaga **todos** os dados, inclusive o secret, e não dá para desfazer:

```bash
databricks bundle destroy -t dev --profile emendas
```

```sql
DROP CATALOG emendas_dev CASCADE;
```

---

## 10. Limitações conhecidas

- **A extração de um ano é sempre completa.** A API não filtra por data de alteração, então não dá para pedir só as
  emendas que mudaram. Em escala maior, o caminho seria o arquivo completo do Portal (um download no lugar de ~1.300
  chamadas) ou uma fonte com data de atualização.
- **A data do arquivo é um indício, não uma garantia.** Nos testes, arquivo e API ficaram parados juntos, mas ainda não
  foi observada uma publicação nova. A extração obrigatória a cada 7 dias limita esse risco.
- **Não há histórico de extrações.** Só dá para responder quanto foi pago até agora, não quanto estava pago em uma data
  passada. O Change Data Feed mostra as mudanças recentes, mas não substitui um histórico.
- **A estabilidade da chave tem pouca evidência.** Entre as fotos comparadas, nenhuma emenda mudou de local, mas também
  nada mudou no Portal. A regra 1, a regra 4 e o `DELETE` do `MERGE` protegem contra esse caso.
- **Os anos não são diretamente comparáveis** no percentual total: os mais antigos tiveram mais tempo para pagar.
- **O Power BI é atualizado à mão.** O arquivo do Power BI Desktop não se atualiza sozinho quando o job termina. Para isso, o
  relatório precisaria estar publicado no Power BI Service.
- **`prod` está configurado, mas não foi implantado.** Ele precisa do secret criado no catálogo `emendas`.
- **Extração lenta por desenho:** ~1 s por página (limite da API), cerca de 10 minutos por ano.
- **Locais genéricos:** "Nacional" e "MÚLTIPLO" aparecem em cerca de metade das linhas, o que limita análises
  geográficas.

---

## 11. Roadmap

- [ ] CI com `databricks bundle validate --strict` em pull request
- [ ] `permissions` e `run_as` no target `prod`
- [ ] Carga histórica de mais anos (o ano já é parâmetro)
- [ ] Arquivo completo do Portal como fonte alternativa, para cargas maiores
- [ ] SCD Tipo 2 na Silver, a partir do Change Data Feed
- [ ] Atualização automática do Power BI: publicar no Power BI Service e usar a
  [task do Power BI](https://docs.databricks.com/aws/en/jobs/powerbi) depois da Gold

---

## 12. Estrutura do repositório

```
.
├── databricks.yml                    # bundle: variáveis e targets dev/prod
├── resources/
│   └── pipeline_emendas.job.yml      # job: 7 tasks, dependências, parâmetros, agendamento
├── src/
│   ├── 01_bronze.py                  # API → landing (Volume) → Bronze, parametrizado por ano
│   ├── 02_silver.py                  # Bronze → Silver (contrato + DQ + MERGE)
│   └── 03_gold.sql                   # Silver → Gold (2 tabelas + conferências)
├── powerbi/
│   ├── emendas.pbip                  # abre o relatório no Power BI Desktop
│   ├── emendas.SemanticModel/        # tabelas, ligações e medidas, em texto
│   └── emendas.Report/               # páginas, visuais e tema
├── docs/                             # imagens do job e do relatório usadas neste README
├── .gitignore
└── README.md
```
