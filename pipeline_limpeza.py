"""
pipeline_limpeza.py
===================
Pipeline de limpeza (ETL) das vendas de um pequeno e-commerce.

ETL = Extract (ler) -> Transform (limpar/transformar) -> Load (salvar).

Etapas:
  1. EXTRACT   : ler `vendas_brutas_antes.csv`
  2. TRANSFORM : padronizar textos, datas e valores; remover duplicados;
                 tratar nulos/inválidos; criar colunas calculadas
  3. LOAD      : salvar em `vendas_limpas_depois.csv` e no SQLite (`ecommerce.db`)
  4. ANALYZE   : rodar 3 consultas SQL e imprimir os resultados

Uso (com `vendas_brutas_antes.csv` na mesma pasta deste script):
    python pipiline_limpeza.py
"""

import sqlite3
from contextlib import closing
from pathlib import Path

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# CONFIGURAÇÕES (caminhos e dicionários em um só lugar = fácil de manter)
# ---------------------------------------------------------------------------

PASTA = Path(__file__).resolve().parent
ARQUIVO_ENTRADA = PASTA / "vendas_brutas_antes.csv"
ARQUIVO_SAIDA_CSV = PASTA / "vendas_limpas_depois.csv"
ARQUIVO_BANCO = PASTA / "ecommerce.db"

# Dicionário "forma normalizada -> nome oficial da categoria".
# Depois de tirar acentos e deixar minúsculo, todas as variações caem em uma
# destas chaves. Ex.: "ELETRÔNICOS" -> "eletronicos" -> "Eletrônicos".
MAPA_CATEGORIAS = {
    "eletronicos": "Eletrônicos",
    "eletronico": "Eletrônicos",
    "vestuario": "Vestuário",
    "casa e cozinha": "Casa e Cozinha",
    "moveis": "Móveis",
    "movel": "Móveis",
    "livros": "Livros",
    "livro": "Livros",
}

# Dicionário "nome do mês (sem acento, minúsculo) -> número do mês".
# Aceita português (completo e abreviado) e inglês abreviado/completo.
MESES = {
    "janeiro": 1, "jan": 1, "january": 1,
    "fevereiro": 2, "fev": 2, "feb": 2, "february": 2,
    "marco": 3, "mar": 3, "march": 3,
    "abril": 4, "abr": 4, "apr": 4, "april": 4,
    "maio": 5, "mai": 5, "may": 5,
    "junho": 6, "jun": 6, "june": 6,
    "julho": 7, "jul": 7, "july": 7,
    "agosto": 8, "ago": 8, "aug": 8, "august": 8,
    "setembro": 9, "set": 9, "sep": 9, "sept": 9, "september": 9,
    "outubro": 10, "out": 10, "oct": 10, "october": 10,
    "novembro": 11, "nov": 11, "november": 11,
    "dezembro": 12, "dez": 12, "dec": 12, "december": 12,
}

# Formatos numéricos de data que vamos tentar, um por vez, na ordem abaixo
FORMATOS_NUMERICOS = ["%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y", "%d/%m/%y", "%Y%m%d"]

# Preposições de nomes próprios que devem ficar em minúsculo ("João da Silva")
REGEX_PREPOSICOES = r"\b(Da|De|Do|Das|Dos|E)\b"

# Guarda quantas linhas cada etapa removeu: usado no relatório final
RELATORIO: dict[str, int] = {}


# ===========================================================================
# 1) EXTRACT - LEITURA
# ===========================================================================


def carregar_dados(caminho: Path) -> pd.DataFrame:
    """Lê o CSV bruto. Tudo é lido como TEXTO para o pandas não 'adivinhar' tipos."""
    # Tratamento de erro: se o arquivo não existir, damos uma mensagem clara
    # em vez do erro técnico longo do Python.
    if not caminho.exists():
        raise FileNotFoundError(
            f"Arquivo '{caminho.name}' não encontrado. "
            "Coloque o arquivo na mesma pasta do script e rode novamente."
        )

    # dtype=str: lê TODAS as colunas como texto. Sem isso, o pandas poderia
    # converter colunas sozinho e "esconder" a sujeira ('R$ 10,00' vira NaN, etc.).
    # Células vazias e "N/A" viram NaN (o "nulo" do pandas/NumPy) automaticamente.
    df = pd.read_csv(caminho, dtype=str)
    if df.empty:
        raise ValueError("O CSV de entrada não contém nenhuma linha de venda.")
    colunas_obrigatorias = {
        "id_pedido", "data_venda", "cliente", "produto", "categoria",
        "preco_unitario", "quantidade",
    }
    faltantes = colunas_obrigatorias.difference(df.columns)
    if faltantes:
        raise ValueError(
            "CSV sem colunas obrigatórias: " + ", ".join(sorted(faltantes))
        )
    return df


def diagnostico(df: pd.DataFrame, titulo: str) -> None:
    """Imprime um 'raio-x' rápido do DataFrame."""
    print(f"\n--- {titulo} ---")
    print(f"Linhas: {len(df)}")
    # .isna() marca True onde é nulo; .sum() conta os True por coluna
    print("Nulos por coluna:")
    print(df.isna().sum().to_string())
    # .duplicated() marca como True as repetições (a 1ª ocorrência fica False)
    print(f"IDs de pedido duplicados: {df.duplicated(subset='id_pedido').sum()}")


# ===========================================================================
# 2) TRANSFORM - FUNÇÕES DE LIMPEZA (uma por tipo de problema)
# ===========================================================================


def limpar_espacos(serie: pd.Series) -> pd.Series:
    """Remove espaços das bordas e reduz espaços múltiplos a um só."""
    return (
        serie
        .str.strip()                           # tira espaços do início e do fim
        .str.replace(r"\s+", " ", regex=True)  # regex: 1 ou mais espaços -> 1 espaço
        .replace({"": pd.NA})                  # texto vazio vira nulo de verdade
    )


def padronizar_clientes(serie: pd.Series) -> pd.Series:
    """'  mARIA  de souza ' -> 'Maria de Souza'; nulos -> 'Não Informado'."""
    nomes = limpar_espacos(serie).str.title()  # title(): primeira letra de cada palavra maiúscula
    # title() deixa "Da", "De"...: usamos uma função (lambda) para minusculizar cada ocorrência
    nomes = nomes.str.replace(REGEX_PREPOSICOES, lambda m: m.group(1).lower(), regex=True)
    return nomes.fillna("Não Informado")       # fillna: troca nulos por um valor padrão


def padronizar_produtos(serie: pd.Series) -> pd.Series:
    """Só limpa espaços; os nomes de produto já têm capitalização correta."""
    return limpar_espacos(serie)


def remover_acentos(serie: pd.Series) -> pd.Series:
    """'março' -> 'marco', 'Eletrônicos' -> 'Eletronicos'."""
    # Remoção de acentos em 3 passos:
    #   normalize('NFKD') separa a letra do acento (é -> e + ´)
    #   encode('ascii', 'ignore') descarta o que não é ASCII (o acento some)
    #   decode('ascii') volta para texto comum
    return (
        serie.str.normalize("NFKD")
        .str.encode("ascii", errors="ignore")
        .str.decode("ascii")
    )


def padronizar_categorias(serie: pd.Series) -> pd.Series:
    """'ELETRÔNICOS', 'eletronico', ' Eletronicos ' -> 'Eletrônicos'."""
    texto = limpar_espacos(serie).str.lower()                  # tudo minúsculo
    texto = texto.str.replace("&", "e", regex=False)           # 'casa & cozinha' -> 'casa e cozinha'
    texto = remover_acentos(texto)
    # .map(dicionario): troca cada valor pela chave correspondente; o que não
    # existir no dicionário vira NaN (tratamos esses casos mais adiante)
    return texto.map(MAPA_CATEGORIAS)


def _datas_por_extenso(texto: pd.Series) -> pd.Series:
    """'9 nov de 2021', '09 de novembro de 2021' e 'nov 9, 2021' -> datetime."""
    # str.extract com regex: cada grupo entre parênteses vira uma coluna.
    #   Português: dia + mês (nome) + ano, com ou sem "de"   -> colunas: 0=dia, 1=mês, 2=ano
    #   Inglês:    mês (nome) + dia + vírgula + ano          -> colunas: 0=mês, 1=dia, 2=ano
    pt = texto.str.extract(r"^(\d{1,2}) (?:de )?([a-z]+) (?:de )?(\d{4})$")
    en = texto.str.extract(r"^([a-z]+) (\d{1,2}), (\d{4})$")
    en = en[[1, 0, 2]]       # reordena as colunas do inglês para ficar igual ao português
    en.columns = pt.columns  # mesmos nomes de coluna, para o fillna alinhar

    # fillna(DataFrame): onde o padrão português não casou (NaN), usa o inglês
    partes = pt.fillna(en)

    # .map(MESES): troca o nome do mês pelo número (nome desconhecido vira NaN)
    dia = pd.to_numeric(partes[0], errors="coerce")
    mes = partes[1].map(MESES)
    ano = pd.to_numeric(partes[2], errors="coerce")

    # to_datetime aceita um DataFrame com colunas year/month/day e monta a data.
    # Dias impossíveis (ex.: 31 de fevereiro) viram NaT por causa de errors='coerce'.
    return pd.to_datetime(pd.DataFrame({"year": ano, "month": mes, "day": dia}), errors="coerce")


def _datas_serial_excel(texto: pd.Series) -> pd.Series:
    """'44509' (número serial do Excel) -> 2021-11-09."""
    # fullmatch(\d{5}): só números com exatamente 5 dígitos (evita confundir com '20211109')
    so_serial = texto.where(texto.str.fullmatch(r"\d{5}", na=False))
    # O Excel conta os dias a partir de 30/12/1899: por isso origin='1899-12-30', unit='D' (dias)
    return pd.to_datetime(pd.to_numeric(so_serial, errors="coerce"), unit="D", origin="1899-12-30")


def padronizar_datas(serie: pd.Series) -> pd.Series:
    """Converte dezenas de formatos de data para datetime; lixo vira NaT."""
    # Minúsculo, sem acento ('Março' -> 'marco'), sem ponto ('nov.' -> 'nov') e sem espaços sobrando
    texto = remover_acentos(limpar_espacos(serie).str.lower()).str.replace(".", "", regex=False)

    # Começa com uma coluna 100% vazia (NaT) e vai preenchendo, tentativa por tentativa.
    resultado = pd.Series(pd.NaT, index=texto.index, dtype="datetime64[ns]")

    # 1) Formatos numéricos. `format` EXPLÍCITO evita ambiguidade (05/03 é 5 de março, não 3 de maio).
    #    errors='coerce': o que não casar com o formato vira NaT, sem quebrar o script.
    for formato in FORMATOS_NUMERICOS:
        tentativa = pd.to_datetime(texto, format=formato, errors="coerce")
        # fillna: só preenche onde AINDA está vazio (a primeira tentativa que acertar vence)
        resultado = resultado.fillna(tentativa)

    # 2) Datas por extenso e 3) número serial do Excel
    resultado = resultado.fillna(_datas_por_extenso(texto))
    resultado = resultado.fillna(_datas_serial_excel(texto))
    return resultado


def limpar_moeda(serie: pd.Series) -> pd.Series:
    """Converte moedas BR/US válidas em número; formatos inválidos viram NaN."""
    texto = limpar_espacos(serie).str.replace(r"R\$", "", regex=True).str.replace(
        " ", "", regex=False
    )
    formato_br = texto.str.fullmatch(r"-?(?:\d+|\d{1,3}(?:\.\d{3})+),\d{1,2}", na=False)
    formato_us = texto.str.fullmatch(
        r"-?(?:\d+|\d{1,3}(?:,\d{3})+)(?:\.\d{1,2})?", na=False
    )
    convertido = texto.where(formato_us).str.replace(",", "", regex=False)
    formato_brasileiro = texto.str.replace(".", "", regex=False).str.replace(",", ".", regex=False)
    convertido = convertido.where(~formato_br, formato_brasileiro)
    return pd.to_numeric(convertido, errors="coerce")


def limpar_quantidade(serie: pd.Series) -> pd.Series:
    """Aceita quantidades inteiras, com sufixo opcional 'un'; lixo vira NaN."""
    texto = limpar_espacos(serie).str.lower()
    numeros = texto.str.extract(r"^([+-]?\d+)(?:[.,]0+)?\s*(?:un(?:idades?)?)?$", expand=False)
    return pd.to_numeric(numeros, errors="coerce")


def invalidar_nao_positivos(serie: pd.Series) -> pd.Series:
    """Preço/quantidade <= 0 não faz sentido em venda: vira NaN para ser tratado."""
    # Comparações com NaN dão False, então NaN continua NaN (nada quebra)
    return pd.Series(np.where(serie > 0, serie, np.nan), index=serie.index)


# ===========================================================================
# 2.1) TRANSFORM - ORQUESTRAÇÃO
# ===========================================================================


def transformar(bruto: pd.DataFrame) -> pd.DataFrame:
    """Aplica todas as limpezas na ordem correta e devolve o DataFrame limpo."""
    # .copy(): trabalhamos em uma cópia, preservando o DataFrame original
    RELATORIO.clear()
    df = bruto.copy()

    # --- (a) Padronização de textos -----------------------------------------
    df["id_pedido"] = limpar_espacos(df["id_pedido"])
    df["cliente"] = padronizar_clientes(df["cliente"])
    df["produto"] = padronizar_produtos(df["produto"])
    df["categoria"] = padronizar_categorias(df["categoria"])

    # --- (b) Datas ----------------------------------------------------------
    df["data_venda"] = padronizar_datas(df["data_venda"])

    # --- (c) Valores monetários e quantidades -------------------------------
    df["preco_unitario"] = invalidar_nao_positivos(limpar_moeda(df["preco_unitario"]))
    df["quantidade"] = invalidar_nao_positivos(limpar_quantidade(df["quantidade"]))

    # IDs ausentes não permitem identificar pedidos com segurança.
    ids_ausentes = df["id_pedido"].isna()
    RELATORIO["linhas_sem_id_removidas"] = int(ids_ausentes.sum())
    df = df.loc[~ids_ausentes].copy()

    # --- (d) Duplicidades ---------------------------------------------------
    # Mescla registros parciais do mesmo pedido; valores não nulos divergentes
    # são erro na origem e não podem ser descartados silenciosamente.
    campos_venda = [
        "data_venda", "cliente", "produto", "categoria",
        "preco_unitario", "quantidade",
    ]
    repetidos = df[df.duplicated(subset="id_pedido", keep=False)]
    divergencias = repetidos.groupby("id_pedido")[campos_venda].nunique(
        dropna=True
    ).gt(1).any(axis=1)
    if divergencias.any():
        ids = ", ".join(map(str, divergencias[divergencias].index[:5]))
        raise ValueError(
            "IDs de pedido repetidos com dados divergentes: "
            f"{ids}. Revise o CSV antes de continuar."
        )

    antes = len(df)
    df = df.groupby("id_pedido", as_index=False, sort=False).first()
    RELATORIO["duplicados_removidos"] = antes - len(df)

    # --- (e) Categoria nula: recuperar a partir do produto -------------------
    # Se o mesmo produto aparece em outras linhas COM categoria, usamos a mais
    # frequente (moda). É melhor do que descartar a venda.
    categoria_por_produto = df.groupby("produto")["categoria"].agg(
        lambda s: s.mode().iat[0] if not s.mode().empty else np.nan
    )
    df["categoria"] = df["categoria"].fillna(df["produto"].map(categoria_por_produto))
    df["categoria"] = df["categoria"].fillna("Não Classificado")  # último recurso

    # --- (f) Preço nulo: imputar com a MEDIANA do mesmo produto --------------
    # groupby + transform('median') devolve, para cada linha, a mediana do seu
    # produto (mesmo tamanho do DataFrame). Mediana é mais robusta que a média
    # contra valores extremos.
    mediana_produto = df.groupby("produto")["preco_unitario"].transform("median")
    nulos_preco = df["preco_unitario"].isna().sum()
    df["preco_unitario"] = df["preco_unitario"].fillna(mediana_produto)
    RELATORIO["precos_imputados_pela_mediana"] = int(nulos_preco - df["preco_unitario"].isna().sum())

    # --- (g) Remover linhas que não dá para recuperar -------------------------
    # Sem data válida não sabemos QUANDO vendeu; sem quantidade não sabemos
    # QUANTO vendeu (inventar seria falsear o faturamento).
    RELATORIO["linhas_sem_data"] = int(df["data_venda"].isna().sum())
    RELATORIO["linhas_sem_quantidade"] = int(df["quantidade"].isna().sum())
    RELATORIO["linhas_sem_preco"] = int(df["preco_unitario"].isna().sum())
    antes = len(df)
    df = df.dropna(subset=["data_venda", "quantidade", "preco_unitario"])
    RELATORIO["linhas_descartadas_irrecuperaveis"] = antes - len(df)

    # --- (h) Tipos finais -----------------------------------------------------
    df["quantidade"] = df["quantidade"].astype(int)  # agora sem NaN, pode ser inteiro

    # --- (i) Colunas calculadas ----------------------------------------------
    # valor_total = preço x quantidade; round(2) = 2 casas decimais (centavos)
    df["valor_total"] = (df["preco_unitario"] * df["quantidade"]).round(2)

    # ticket_medio = gasto médio por pedido de CADA cliente. groupby + transform('mean')
    # calcula a média por cliente e repete o valor em cada linha desse cliente.
    df["ticket_medio"] = df.groupby("cliente")["valor_total"].transform("mean").round(2)

    # ano_mes (ex.: '2024-03'): útil para análises mensais. to_period('M') agrupa por mês.
    df["ano_mes"] = df["data_venda"].dt.to_period("M").astype(str)

    # Data como texto ISO ('2024-03-05'): formato que o SQLite entende e ordena bem
    df["data_venda"] = df["data_venda"].dt.strftime("%Y-%m-%d")

    # Ordena por data e refaz o índice (0, 1, 2...) para ficar organizado
    return df.sort_values(["data_venda", "id_pedido"]).reset_index(drop=True)


# ===========================================================================
# 3) LOAD - SALVAR
# ===========================================================================


def salvar_csv(df: pd.DataFrame, caminho: Path) -> None:
    """Salva o DataFrame limpo em CSV (sem a coluna de índice do pandas)."""
    df.to_csv(caminho, index=False, encoding="utf-8")


def salvar_sqlite(df: pd.DataFrame, conexao: sqlite3.Connection) -> None:
    """Grava o DataFrame na tabela `vendas` do SQLite."""
    # if_exists='replace': recria a tabela a cada execução (o pipeline é re-executável
    # sem acumular dados duplicados). index=False: não cria coluna de índice.
    df.to_sql("vendas", conexao, if_exists="replace", index=False)


# ===========================================================================
# 4) ANALYZE - CONSULTAS SQL
# ===========================================================================

CONSULTAS = {
    "1) Faturamento por categoria": """
        SELECT
            categoria,
            COUNT(*)                       AS qtd_pedidos,          -- COUNT(*): nº de linhas do grupo
            SUM(quantidade)                AS unidades_vendidas,    -- SUM: soma por grupo
            ROUND(SUM(valor_total), 2)     AS faturamento,
            ROUND(AVG(valor_total), 2)     AS ticket_medio_pedido   -- AVG: média por grupo
        FROM vendas
        GROUP BY categoria                                         -- agrupa: 1 linha por categoria
        ORDER BY faturamento DESC;                                 -- maior faturamento primeiro
    """,
    "2) Top 5 clientes por valor gasto": """
        SELECT
            cliente,
            COUNT(*)                       AS qtd_pedidos,
            ROUND(SUM(valor_total), 2)     AS total_gasto
        FROM vendas
        WHERE cliente <> 'Não Informado'                           -- WHERE filtra ANTES de agrupar
        GROUP BY cliente
        ORDER BY total_gasto DESC
        LIMIT 5;                                                   -- LIMIT: só as 5 primeiras linhas
    """,
    "3) Top 5 produtos mais vendidos (unidades)": """
        SELECT
            produto,
            categoria,
            SUM(quantidade)                AS unidades_vendidas,
            ROUND(SUM(valor_total), 2)     AS faturamento
        FROM vendas
        GROUP BY produto, categoria
        ORDER BY unidades_vendidas DESC, faturamento DESC          -- desempate por faturamento
        LIMIT 5;
    """,
}


def executar_consultas(conexao: sqlite3.Connection) -> None:
    """Roda cada consulta e imprime o resultado como tabela no terminal."""
    for titulo, sql in CONSULTAS.items():
        # read_sql_query executa o SQL e já devolve o resultado como DataFrame
        resultado = pd.read_sql_query(sql, conexao)
        print(f"\n=== {titulo} ===")
        print(resultado.to_string(index=False))


# ===========================================================================
# EXECUÇÃO
# ===========================================================================


def main() -> None:
    try:
        # 1) EXTRACT
        bruto = carregar_dados(ARQUIVO_ENTRADA)
        diagnostico(bruto, "ANTES da limpeza (dados brutos)")

        # 2) TRANSFORM
        limpo = transformar(bruto)
        diagnostico(limpo, "DEPOIS da limpeza (dados limpos)")

        print("\n--- Resumo das correções ---")
        for descricao, valor in RELATORIO.items():
            print(f"{descricao}: {valor}")
        print(f"Linhas: {len(bruto)} -> {len(limpo)}")

        # 3) LOAD
        salvar_csv(limpo, ARQUIVO_SAIDA_CSV)
        # closing(): garante que a conexão com o banco seja FECHADA ao final do
        # bloco `with`, mesmo se ocorrer algum erro no meio do caminho.
        with closing(sqlite3.connect(ARQUIVO_BANCO)) as conexao:
            salvar_sqlite(limpo, conexao)
            print(f"\nSalvo: {ARQUIVO_SAIDA_CSV.name} e {ARQUIVO_BANCO.name} (tabela 'vendas')")

            # 4) ANALYZE
            executar_consultas(conexao)

    except FileNotFoundError as erro:
        print(f"[ERRO] {erro}")
    except ValueError as erro:
        print(f"[ERRO NOS DADOS] {erro}")
    except sqlite3.Error as erro:
        print(f"[ERRO NO BANCO] {erro}")


if __name__ == "__main__":
    main()
