# Pipeline de Limpeza e Tratamento de Dados de Vendas — E-commerce

![Python](https://img.shields.io/badge/Python-3776AB?style=flat&logo=python&logoColor=white)
![Pandas](https://img.shields.io/badge/Pandas-150458?style=flat&logo=pandas&logoColor=white)
![NumPy](https://img.shields.io/badge/NumPy-013243?style=flat&logo=numpy&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-4479A1?style=flat&logo=sqlite&logoColor=white)
![SQLite](https://img.shields.io/badge/SQLite-003B57?style=flat&logo=sqlite&logoColor=white)

## Sobre o projeto

Este projeto consiste no desenvolvimento de um pipeline ETL (Extract, Transform, Load) para limpeza, padronização e tratamento de dados de vendas de um e-commerce.

O objetivo é transformar uma base de dados bruta, contendo inconsistências em diferentes campos, em uma estrutura organizada e adequada para consultas e análises.

Durante o processamento, são aplicadas técnicas de manipulação de dados com Pandas e NumPy, conversão de tipos, tratamento de valores ausentes, identificação de duplicidades e validação de informações.

Após o tratamento, os dados são exportados para um novo arquivo CSV e armazenados em um banco de dados SQLite, permitindo também a realização de consultas analíticas utilizando SQL.

## Objetivos

- Desenvolver um fluxo de processamento de dados utilizando Python.
- Identificar e tratar inconsistências em bases de vendas.
- Padronizar informações textuais, datas e valores monetários.
- Aplicar técnicas de tratamento de valores ausentes.
- Identificar registros duplicados e verificar divergências.
- Criar novas variáveis para facilitar análises.
- Armazenar os dados tratados em CSV e SQLite.
- Realizar consultas analíticas utilizando SQL.

## Tecnologias utilizadas

| Tecnologia | Aplicação no projeto |
|---|---|
| Python | Desenvolvimento e execução do pipeline |
| Pandas | Leitura, limpeza, transformação e manipulação dos dados |
| NumPy | Operações numéricas e tratamento de valores inválidos |
| SQLite | Armazenamento dos dados tratados |
| SQL | Consultas e análises dos dados |
| Regex | Identificação e padronização de padrões textuais |

## Estrutura do pipeline

O processamento está organizado em quatro etapas:

### 1. Extract — Extração

Leitura do arquivo CSV original utilizando Pandas.

Nesta etapa são realizadas verificações iniciais, incluindo:

- Existência do arquivo de entrada.
- Verificação de colunas obrigatórias.
- Verificação de registros vazios.
- Diagnóstico inicial de valores ausentes e duplicidades.

Os dados são inicialmente carregados como texto para permitir maior controle sobre as conversões e o tratamento das informações.

### 2. Transform — Transformação

Etapa responsável pela limpeza e padronização dos dados.

**Padronização textual:**
- Remoção de espaços desnecessários.
- Padronização dos nomes dos clientes.
- Normalização dos nomes de categorias.
- Remoção de acentos para identificação de variações.
- Utilização de dicionários para padronização das categorias.

**Tratamento de datas:**
- Conversão de diferentes formatos de datas.
- Reconhecimento de meses em português e inglês.
- Tratamento de datas no formato serial do Excel.
- Conversão de datas inválidas para valores ausentes.

**Tratamento de valores monetários e quantidades:**
- Identificação de formatos monetários brasileiros e americanos.
- Conversão de valores para tipos numéricos.
- Identificação de preços e quantidades inválidos.
- Conversão de quantidades para números inteiros.

**Tratamento de valores ausentes:**
- Substituição de clientes ausentes por "Não Informado".
- Recuperação de categorias com base no produto.
- Imputação de preços ausentes utilizando a mediana do respectivo produto.
- Remoção de registros que possuem informações essenciais irrecuperáveis.

**Tratamento de duplicidades:**
- Identificação de IDs de pedidos repetidos.
- Verificação de divergências entre registros do mesmo pedido.
- Interrupção do processamento quando são identificadas informações divergentes.
- Remoção de registros duplicados após a validação.

**Criação de novas colunas:**

| Coluna | Descrição |
|---|---|
| `valor_total` | Resultado da multiplicação do preço unitário pela quantidade |
| `ticket_medio` | Média do valor total por cliente |
| `ano_mes` | Referência mensal da venda no formato AAAA-MM |

### 3. Load — Carregamento

Após a transformação, os dados são armazenados em dois formatos:

- **CSV:** geração do arquivo `vendas_limpas_depois.csv`.
- **SQLite:** armazenamento dos dados na tabela `vendas`, dentro do banco `ecommerce.db`.

O carregamento no SQLite utiliza a substituição da tabela existente, evitando o acúmulo de registros entre execuções do pipeline.

### 4. Analyze — Análise com SQL

Após o carregamento, o projeto executa três consultas SQL para explorar os dados tratados.

**Consulta 1 — Faturamento por categoria**

Apresenta:
- Quantidade de pedidos.
- Unidades vendidas.
- Faturamento por categoria.
- Ticket médio dos pedidos por categoria.

**Consulta 2 — Os cinco clientes com maior valor gasto**

Identifica os clientes com maior volume financeiro de compras, desconsiderando registros identificados como "Não Informado".

**Consulta 3 — Os cinco produtos mais vendidos**

Apresenta os produtos com maior quantidade de unidades vendidas, incluindo suas categorias e respectivos faturamentos.

## Estrutura dos arquivos

```text
pipeline-limpeza-vendas-ecommerce/
│
├── vendas_brutas_antes.csv
├── vendas_limpas_depois.csv
├── ecommerce.db
├── pipiline_limpeza.py
├── requirements.txt
├── README.md
└── .gitignore
```

O arquivo `vendas_brutas_antes.csv` contém os dados originais.

O arquivo `vendas_limpas_depois.csv` é gerado automaticamente durante a execução do pipeline.

O banco `ecommerce.db` também é criado automaticamente e contém a tabela `vendas`.

## Como executar o projeto

### Pré-requisitos

- Python 3 instalado.
- Pip para gerenciamento das dependências.

### 1. Clone o repositório

```bash
git clone https://github.com/SEU-USUARIO/pipeline-limpeza-vendas-ecommerce.git
```

### 2. Entre na pasta do projeto

```bash
cd pipeline-limpeza-vendas-ecommerce
```

### 3. Instale as dependências

```bash
python -m pip install -r requirements.txt
```

### 4. Execute o pipeline

```bash
python pipiline_limpeza.py
```

Após a execução, o programa apresentará um diagnóstico dos dados antes e depois da limpeza, um resumo das correções realizadas e os resultados das consultas SQL.

Os arquivos tratados serão gerados na pasta do projeto.

## Resultados esperados

Ao executar o pipeline, espera-se obter:

- Dados com padrões textuais uniformizados.
- Datas convertidas para um formato padronizado.
- Valores monetários e quantidades em formatos numéricos.
- Tratamento de valores ausentes e registros inválidos.
- Identificação e tratamento de duplicidades.
- Novas colunas para facilitar análises.
- Arquivo CSV com os dados tratados.
- Banco SQLite para consultas analíticas.

## Aprendizados e competências desenvolvidas

O desenvolvimento deste projeto proporcionou a aplicação prática de conceitos relacionados à manipulação e ao processamento de dados, incluindo:

- Manipulação de DataFrames e Series com Pandas.
- Utilização de funções vetorizadas e operações com NumPy.
- Agrupamentos e transformações utilizando `groupby()`.
- Tratamento de valores ausentes com `fillna()`.
- Conversão de tipos com `to_numeric()` e `to_datetime()`.
- Manipulação de strings e expressões regulares.
- Identificação de duplicidades e validação de dados.
- Integração entre Python e SQLite.
- Construção e execução de consultas SQL analíticas.
- Organização de um fluxo de processamento ETL.

## Possíveis melhorias futuras

- Implementação de testes automatizados com Pytest.
- Separação do pipeline em módulos.
- Implementação de logs de execução.
- Criação de validações adicionais de qualidade dos dados.
- Desenvolvimento de um fluxo automatizado de execução.
- Expansão das análises utilizando SQL.

---

**Projeto desenvolvido para fins de estudo e prática em Engenharia de Dados.**