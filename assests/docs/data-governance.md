# Governança de dados

## Responsabilidades das camadas

- **Raw:** preserva os lotes JSON coletados do Reddit, particionados por subreddit e data de ingestão.
- **Trusted:** transforma cada lote em Parquet com um esquema fixo e preserva as partições da raw.
- **Refined:** usa os dados da trusted para produzir agregações, como o volume diário de posts por subreddit.

## Taxonomia

Os nomes de tabelas e colunas usam `snake_case`. Identificadores terminam em `_id`, instantes em `_at` e contagens em `_count`. Os instantes do esquema são representados em UTC. O mapeamento abaixo registra os nomes de origem quando eles diferem dos nomes na trusted.

### `trusted.reddit_posts`

Contrato inicial para implementação. A origem são os lotes JSON em `raw/reddit/`: cada arquivo contém uma lista de páginas, com os posts em `data.children[].data` de cada página. O destino é `trusted/reddit/`, com um Parquet por arquivo de origem e uma linha por post no lote.

| Coluna | Tipo lógico | Aceita nulo? | Origem e significado |
| --- | --- | --- | --- |
| `post_id` | string | Não | `id` do Reddit, sem o prefixo `t3_`. Identifica o post, mas pode se repetir entre lotes. |
| `subreddit` | string | Não | Partição Hive `subreddit` da origem. |
| `title` | string | Não | `title`: título do post. |
| `body` | string | Sim | `selftext`: texto do post. Preserva a string vazia (`""`) quando enviada pelo Reddit. |
| `created_at` | timestamp UTC | Não | `created_utc`: instante de criação do post, convertido de segundos desde a época Unix. |
| `score` | inteiro | Não | `score`: pontuação observada na coleta. Pode ser negativa. |
| `comment_count` | inteiro | Não | `num_comments`: quantidade de comentários observada na coleta. |
| `year` | inteiro | Não | Partição Hive `year`: ano da ingestão na raw. |
| `month` | inteiro | Não | Partição Hive `month`: mês da ingestão na raw. |
| `day` | inteiro | Não | Partição Hive `day`: dia da ingestão na raw. |

As colunas `subreddit`, `year`, `month` e `day` são lidas do caminho Hive na consulta; não são gravadas dentro do Parquet. Por exemplo, um post criado em 7 de dezembro e coletado na partição de 8 de dezembro tem `created_at` no dia 7 e `day = 8`.

### Processamento e retentativas

Cada chave da raw tem um destino fixo: troca-se o prefixo `raw/` por `trusted/` e a extensão `.json` por `.parquet`. Um lote cujo Parquet já existe é pulado. A publicação condicional no S3 evita que execuções concorrentes sobrescrevam o mesmo destino. Essa regra evita arquivos duplicados por retentativa; o mesmo `post_id` ainda pode aparecer em lotes diferentes.

Se um lote for inválido, a trusted registra a chave e o motivo, não publica um Parquet parcial e continua com os outros lotes. Ao final, `uv run main.py trusted` retorna código `1` se algum lote falhou. Uma retentativa executa o mesmo fluxo e reutiliza a regra de pular os Parquets já existentes.

## Acesso, retenção e exclusão

As permissões de acesso, os prazos de retenção e o tratamento de pedidos de exclusão estão a definir.
