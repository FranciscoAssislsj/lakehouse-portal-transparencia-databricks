# Como executar

[← voltar ao README](../README.md)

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

## Passo 1 · Criar a conta no Databricks

1. Crie uma conta gratuita em [databricks.com/learn/free-edition](https://www.databricks.com/learn/free-edition). Se já
   tem um workspace com Unity Catalog e serverless, use o seu.
2. Entre no workspace e copie o começo do endereço no navegador, até `.com`. Exemplo:
   `https://dbc-1234abcd-56ef.cloud.databricks.com`. Ele será usado no passo 4.

## Passo 2 · Criar a chave da API

1. Abra o [cadastro da API do Portal da Transparência](https://portaldatransparencia.gov.br/api-de-dados/cadastrar-email).
2. Entre com a sua conta **gov.br** e siga as instruções da página, informando o seu e-mail.
3. A chave chega **por e-mail**. Ela é gratuita e pessoal.
4. Guarde a chave em um lugar seguro, como um gerenciador de senhas. **Nunca** a coloque em notebook, arquivo do projeto ou
   commit.

## Passo 3 · Instalar o Git e a Databricks CLI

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

## Passo 4 · Baixar o projeto e entrar no workspace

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

## Passo 5 · Guardar a chave no Databricks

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

## Passo 6 · Publicar e rodar o pipeline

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

## Passo 7 · Ver o resultado

O notebook da Gold já mostra a resposta à pergunta de negócio, sem precisar escrever nenhuma consulta:

1. No menu lateral, abra **Jobs & Pipelines** e clique em `[dev seu_usuario] pipeline_emendas`. Na aba **Runs**, abra a última
   execução.
2. Clique na task **gold**.
3. Vá até a **seção 2**: a tabela mostra, para cada ano e área, o empenhado, o pago e o `pct_pago_total`, que é a resposta
   principal. A **seção 3** mostra o mesmo por tipo de emenda.

Seus números podem ser um pouco diferentes dos que estão em [Resultados](../README.md#1-pergunta-e-resposta), porque o Portal continua registrando
pagamentos.

Para entender como se chegou a esses números, siga o [guia dos notebooks](arquitetura.md#guia-dos-notebooks).

## Passo 8 · Abrir o relatório no Power BI (opcional)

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

## Se algo der errado

| Sintoma | Causa provável | O que fazer |
|---|---|---|
| `databricks` ou `git` não é reconhecido | O terminal foi aberto antes da instalação | Feche e abra o terminal |
| `NOT_FOUND: Secret 'emendas_dev.credenciais.chave_api' does not exist` | A chave não foi criada ou está com outro nome | Refaça o passo 5 e confira com `list-secrets` |
| Uma task `bronze` falha com erro **401** | A chave está errada ou foi colada com espaço | Apague o secret e crie de novo com a chave certa |
| Uma task `bronze` desiste com **429** ou **5xx** | O limite da API foi atingido ou o Portal está instável | Espere alguns minutos e rode de novo |
| Uma task falha com `AssertionError` ou, na Gold, com uma mensagem que começa com `Gold:` | Uma conferência não bateu; a mensagem diz qual | Leia a mensagem: o pipeline parou de propósito, sem publicar dado errado |
| Power BI: `Host is not a valid domain name: SEU-WORKSPACE...` | Os parâmetros ainda têm o texto de exemplo | Clique em **Cancel** e preencha `servidor` e `caminho_http` (passo 8) |

Depois de corrigir, rode de novo o comando `run` ou, na página da execução, use **Repair run** para refazer só o que falhou.

## Opções

**Variáveis do bundle** ([databricks.yml](../databricks.yml)), que viram parâmetros do job:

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
