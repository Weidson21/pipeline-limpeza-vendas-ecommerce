# Limpeza de vendas de uma loja online

Este projeto organiza uma planilha de vendas que tem informações em formatos diferentes, como datas, preços e nomes de categorias. No final, cria uma nova planilha mais fácil de consultar.

## Como usar

Você precisa ter o Python instalado. Abra o terminal na pasta do projeto e rode estes comandos:

```bash
python -m pip install -r requirements.txt
python pipiline_limpeza.py
```

O primeiro comando instala as bibliotecas usadas pelo projeto. O segundo faz a limpeza e mostra um resumo das vendas.

## Arquivos

- `vendas_brutas_antes.csv`: planilha original.
- `pipiline_limpeza.py`: programa que organiza os dados.
- `vendas_limpas_depois.csv`: planilha organizada pelo programa.

O arquivo `vendas_limpas_depois.csv` é atualizado toda vez que o programa é executado.
