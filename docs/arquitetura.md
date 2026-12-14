# Arquitetura em detalhe

[← voltar ao README](../README.md)

## Guia dos notebooks

Este documento é um resumo. **A explicação técnica completa está nos notebooks:** antes de cada trecho de código, um texto conta o
que ele faz e por que foi feito assim.

| Se você quer entender... | Abra | Seção do notebook |
|---|---|---|
| Como a API é chamada, com chave, limite e novas tentativas | [01_bronze.py](../src/01_bronze.py) | 3 |
| Como o pipeline decide se vale a pena extrair | [01_bronze.py](../src/01_bronze.py) | 4.1 |
| O que é conferido antes e depois de gravar os arquivos | [01_bronze.py](../src/01_bronze.py) | 4.2 e 4.3 |
| Como o Auto Loader carrega só os arquivos novos | [01_bronze.py](../src/01_bronze.py) | 5 |
| As colunas e os tipos da Silver (contrato) | [02_silver.py](../src/02_silver.py) | 2 |
| As regras de qualidade e o destino de cada uma | [02_silver.py](../src/02_silver.py) | 4 |
| Como o `MERGE` atualiza só o que mudou | [02_silver.py](../src/02_silver.py) | 5 |
| O que mudou na última execução, com o valor antigo e o novo | [02_silver.py](../src/02_silver.py) | 7 |
| Como os percentuais da Gold são calculados | [03_gold.sql](../src/03_gold.sql) | 2 |
| Como a Gold é conferida com a Silver | [03_gold.sql](../src/03_gold.sql) | 4 |

No GitHub, os notebooks aparecem como código com comentários. Para ver os textos formatados e os resultados, abra a execução do
job no Databricks (**Jobs & Pipelines** > `pipeline_emendas` > **Runs**) e clique em uma task.

## Camadas e orquestração

### 1 · Extração: API → landing ([src/01_bronze.py](../src/01_bronze.py))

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

### 2 · Bronze: landing → Delta ([src/01_bronze.py](../src/01_bronze.py))

O Auto Loader lê só a pasta do ano, com `trigger(availableNow=True)`: processa o que é novo e para. Uma tabela
(`emendas_raw`) recebe todos os anos, com **um checkpoint por ano**, o que permite reprocessar um ano sozinho. A pasta
`extracao=` vira coluna, e cada linha ganha `_ingested_at` e `_source_file`. A segunda execução ingere **0 linhas**.

Depois das conferências, o notebook apaga as fotos anteriores **daquele ano** na Bronze e na landing, e confere de novo.
Se alguma conferência falhar, a task para antes da limpeza e nada é apagado.

### 3 · Silver: Bronze → retrato atual ([src/02_silver.py](../src/02_silver.py))

1. Cria a tabela com **schema explícito** (contrato) antes de qualquer dado.
2. Lê só a **última foto** do ano (`extracao` mais recente).
3. Converte os valores, que chegam como texto (`"14.588.000,00"`), para `DECIMAL(18,2)`.
4. Aplica as [regras de qualidade](../README.md#3-evidências).
5. Faz o `MERGE` por chave, **só no ano processado**: atualiza a linha se a foto for mais nova **e** algum campo for
   diferente, insere o que é novo e apaga o que sumiu da foto. Roda o `MERGE` uma segunda vez para provar que ele
   afeta **0 linhas**.

### 4 · Gold: Silver → respostas ([src/03_gold.sql](../src/03_gold.sql))

Duas tabelas 100% SQL. Cada uma é criada com `CREATE OR REPLACE TABLE`, declarando tipo e `COMMENT` de cada coluna, e preenchida com `INSERT INTO ... BY NAME`: `execucao_por_funcao` (responde à pergunta de negócio) e
`execucao_por_tipo_emenda` (o mesmo dinheiro, por tipo de emenda). Os percentuais são calculados **sobre os totais**, não
pela média das emendas. No fim, `assert_true` falha a task se a soma de alguma tabela não for igual à da Silver.

### 5 · Orquestração ([resources/pipeline_emendas.job.yml](../resources/pipeline_emendas.job.yml))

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

![Grafo do job com as 7 tasks concluídas: três da Bronze, três da Silver e a gold](job/execucao_verde.png)

Os 7 minutos da `bronze_2024` incluem cerca de 5 de espera: outra execução ainda estava rodando, e `max_concurrent_runs: 1`
segura a seguinte.

### 6 · Extra opcional: relatório no Power BI ([powerbi/](../powerbi/))

O pipeline termina na Gold. O relatório é um extra, fora do job, para mostrar os dados de forma visual
([como abrir](execucao.md#passo-8--abrir-o-relatório-no-power-bi-opcional)). Ele lê só as duas tabelas Gold e tem duas páginas, aqui com os
três anos somados:

![Visão geral do relatório: 80,8% dos R$ 134,1 bilhões reservados já foram pagos, com o percentual por área e por ano](powerbi/visao_geral.png)

![Detalhe por área: tabela com as 27 áreas, valores reservados e pagos, e o resumo por tipo de emenda](powerbi/dinheiro_por_area.png)

- **Linguagem simples:** o relatório usa "reservado" no lugar de "empenhado", para quem não conhece o termo.
- **Percentuais recalculados:** cada medida divide o total pago pelo total empenhado do que está filtrado. Somar ou tirar a
  média dos percentuais prontos da Gold daria um número errado.
- **Um filtro para as duas tabelas:** a tabela `anos` liga as duas Gold, então escolher um ano vale para a página inteira.
- **Atualização manual:** os dados são importados e ficam guardados no relatório. Depois de uma execução do pipeline, abra o
  arquivo e clique em **Refresh** (Atualizar) para trazer a Gold mais recente.

---

## Stack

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

## Modelo de dados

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

Todas as colunas têm `COMMENT` no Unity Catalog (`DESCRIBE TABLE` mostra a descrição de cada uma).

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

## Segurança da chave de API

- A chave fica num **secret do Unity Catalog** (`<catalogo>.credenciais.chave_api`). O código recebe só o **nome**
  do schema e da key, por parâmetro.
- O Databricks mostra `[REDACTED]` quando um valor de secret aparece numa saída. Isso **não é proteção completa**:
  imprimir a chave caractere a caractere, por exemplo, contorna a máscara. Por isso o código nunca imprime o valor.
- `.gitignore` desde o primeiro commit (`.env`, `*.secret`, `.databricks/` e outros).
- Antes de cada push, o histórico é varrido com `git log -p` / `git grep`. Uma chave que entra num commit continua no
  histórico mesmo depois de apagada; nesse caso, a única saída é revogá-la e gerar outra.


---

## Limitações conhecidas (lista completa)

- **A extração de um ano é sempre completa.** A API não filtra por data de alteração, então não dá para pedir só as
  emendas que mudaram. Em escala maior, o caminho seria o arquivo completo do Portal (um download no lugar de ~1.300
  chamadas) ou uma fonte com data de atualização.
- **A data do arquivo é um indício, não uma garantia.** Até 10/12, arquivo e API ficaram parados juntos; em 14/12, o
  arquivo de 11/12 veio acompanhado de mudanças reais na API (2.108 linhas atualizadas na Silver). Foi uma observação só;
  a extração obrigatória a cada 7 dias limita o risco.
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
