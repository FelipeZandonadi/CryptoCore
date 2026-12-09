# Governança de dados

## Responsabilidades das camadas

- **Raw:** preserva os lotes JSON coletados do Reddit, particionados por subreddit e data de ingestão.
- **Trusted:** transforma cada lote em Parquet com um esquema fixo e preserva as partições da raw.
- **Refined:** usa os dados da trusted para produzir agregações, como o volume diário de posts por subreddit.

## Taxonomia

Tabelas e colunas da trusted e da refined usam nomes em inglês e `snake_case`. As colunas usam um prefixo que indica o significado do dado. Se uma coluna mantém o significado entre camadas, mantém o nome. As partições Hive herdadas da raw preservam os nomes de origem.

| Prefixo | Significado | Exemplo |
| --- | --- | --- |
| `nm_` | Nome de uma entidade. | `nm_author` |
| `ds_` | Texto descritivo ou representação textual, como um caminho relativo ou uma chave de objeto. | `ds_title`, `ds_source_s3_key` |
| `cd_` | Código, categoria ou classificação. | `cd_post_hint` |
| `fl_` | Indicador booleano. `null` indica que o estado não foi informado. | `fl_edited` |
| `dt_` | Data de calendário, sem horário. | `dt_report` |
| `hr_` | Hora do dia, sem data. | `hr_market_open` |
| `dh_` | Data e hora de um instante, em UTC. | `dh_created` |
| `qt_` | Contagem de itens ou ocorrências. | `qt_comments` |
| `nr_` | Número que não representa uma contagem, como pontuação ou posição. | `nr_score` |
| `rt_` | Proporção representada de `0` a `1`. | `rt_upvote` |
| `id_` | Identificador vindo da origem. O sufixo `_fullname` indica que o prefixo do Reddit, como `t3_` ou `t2_`, é preservado. | `id_post`, `id_post_fullname` |
| `sk_` | Chave substituta gerada pelo CryptoCore. | `sk_post` |
| `pk_`, `fk_` | Chave primária e estrangeira: papéis registrados no modelo, sem exigir que a coluna seja renomeada. | `id_post` ou `sk_post`, conforme o modelo |
| `url_` | URL. | `url_target` |
| `json_` | Conteúdo em JSON. | `json_extra_fields` |

## `trusted.reddit_posts`

Contrato inicial para implementação. Cada JSON em `raw/reddit/` contém uma lista de páginas, com os posts em `data.children[].data` de cada página. A trusted grava um Parquet por lote em `trusted/reddit/`. Cada linha representa uma observação de um post no lote. `id_post` identifica o post no Reddit, mas não é chave primária desta tabela: o mesmo post pode aparecer em vários lotes.

O esquema tem **38 colunas: 34 no Parquet e 4 partições Hive**. O contrato se baseia no levantamento de 225 lotes de 9 subreddits, com partições de 6 de abril a 8 de dezembro de 2026: 14.838 registros e 115 campos distintos nos objetos de post. `null` indica ausência de valor ou que o campo não se aplica; `false`, `0` e `""` são preservados como valores distintos.

### Identificação e conteúdo

| Coluna | Tipo lógico | Aceita nulo? | Origem e significado |
| --- | --- | --- | --- |
| `id_post` | string | Não | `id`: identificador do post sem o prefixo `t3_`. |
| `id_post_fullname` | string | Não | `name`: identificador completo do post, com `t3_`. É usado na paginação da raw. |
| `id_subreddit` | string | Não | `subreddit_id`: identificador da comunidade, preservado como recebido. |
| `nm_author` | string | Não | `author`: nome do autor. Preserva `[deleted]` quando enviado. |
| `id_author_fullname` | string | Sim | `author_fullname`: identificador completo do autor. |
| `ds_title` | string | Não | `title`: título do post. |
| `ds_body` | string | Sim | `selftext`: texto do post. Preserva `""` quando enviado. |
| `ds_permalink` | string | Não | `permalink`: caminho relativo do post no Reddit. |
| `url_target` | string | Não | `url`: destino do post, como o próprio Reddit, uma mídia ou um site externo. |
| `nm_domain` | string | Sim | `domain`: domínio informado pelo Reddit. |
| `ds_flair` | string | Sim | `link_flair_text`: texto da categoria atribuída ao post. |
| `id_flair_template` | string | Sim | `link_flair_template_id`: identificador do modelo de flair. |
| `cd_post_hint` | string | Sim | `post_hint`: código de formato sugerido pelo Reddit. |
| `id_crosspost_parent_fullname` | string | Sim | `crosspost_parent`: identificador completo do post original em um crosspost. |

### Datas e engajamento

| Coluna | Tipo lógico | Aceita nulo? | Origem e significado |
| --- | --- | --- | --- |
| `dh_created` | timestamp UTC | Não | `created_utc`: instante de criação do post, convertido de segundos desde a época Unix. |
| `dh_edited` | timestamp UTC | Sim | `edited`: instante da edição quando o Reddit envia um timestamp. Fica `null` se vier `false` ou não houver valor informado. |
| `nr_score` | int64 | Não | `score`: pontuação observada na coleta. Pode ser negativa. |
| `rt_upvote` | float64 | Sim | `upvote_ratio`: proporção de votos positivos na coleta, de `0` a `1`. |
| `qt_comments` | int64 | Não | `num_comments`: quantidade de comentários observada na coleta. |
| `qt_crossposts` | int64 | Sim | `num_crossposts`: quantidade de crossposts observada na coleta. |

### Características e estado

| Coluna | Tipo lógico | Aceita nulo? | Origem e significado |
| --- | --- | --- | --- |
| `fl_edited` | booleano | Sim | `edited`: `true` se veio um timestamp, `false` se veio `false` e `null` se não foi informado. |
| `fl_self_post` | booleano | Sim | `is_self`: indica um post de texto do próprio Reddit. |
| `fl_video` | booleano | Sim | `is_video`: marcação de post em vídeo. |
| `fl_gallery` | booleano | Sim | `is_gallery`: marcação de galeria. A ausência do campo fica `null`. |
| `fl_original_content` | booleano | Sim | `is_original_content`: marcação de conteúdo original. |
| `fl_nsfw` | booleano | Sim | `over_18`: marcação de conteúdo adulto. |
| `fl_spoiler` | booleano | Sim | `spoiler`: marcação de spoiler. |
| `fl_locked` | booleano | Sim | `locked`: indica que a discussão foi bloqueada. |
| `fl_stickied` | booleano | Sim | `stickied`: indica que o post foi destacado no subreddit. |
| `fl_archived` | booleano | Sim | `archived`: indica que o post foi arquivado. |
| `cd_distinguished_role` | string | Sim | `distinguished`: marcação de função, como moderador. |

### Rastreabilidade

| Coluna | Tipo lógico | Aceita nulo? | Origem e significado |
| --- | --- | --- | --- |
| `dh_ingested` | timestamp UTC | Não | Timestamp `tm` na chave do lote da raw, compartilhado por todas as linhas do lote. |
| `ds_source_s3_key` | string | Não | Chave do arquivo JSON de origem no S3. |
| `json_extra_fields` | string com objeto JSON | Não | Campos do objeto do post sem coluna própria, com nomes e valores originais. Se não houver extras, contém `{}`. |

Campos como `gallery_data`, `media_metadata`, `preview`, `poll_data`, `crosspost_parent_list` e `removed_by_category` ficam em `json_extra_fields`, assim como campos novos ainda sem mapeamento. Os valores já mapeados não são repetidos no JSON. Se o `subreddit` do objeto do post tiver grafia diferente da partição, os extras preservam a grafia original e a coluna `subreddit` usa a grafia da partição. A raw preserva o objeto completo para consulta pelo lote de origem.

### Partições Hive

| Coluna | Tipo lógico | Aceita nulo? | Origem e significado |
| --- | --- | --- | --- |
| `subreddit` | string | Não | Subreddit da partição da raw. |
| `year` | inteiro | Não | Ano da partição de ingestão na raw. |
| `month` | inteiro | Não | Mês da partição de ingestão na raw. |
| `day` | inteiro | Não | Dia da partição de ingestão na raw. |

Essas colunas vêm do caminho Hive na consulta e não são gravadas dentro do Parquet. As partições são copiadas da raw sem recalcular a data a partir de `dh_ingested`: em 30 lotes, a data UTC do timestamp e a data da partição divergiram.

### Processamento e retentativas

Cada chave da raw tem um destino fixo: troca-se o prefixo `raw/` por `trusted/` e a extensão `.json` por `.parquet`. Um lote cujo Parquet já existe é pulado. A publicação condicional no S3 evita que execuções concorrentes sobrescrevam o mesmo destino. Essa regra evita arquivos duplicados por retentativa; o mesmo `id_post` ainda pode aparecer em lotes diferentes.

Se um lote for inválido, a trusted registra a chave e o motivo, não publica um Parquet parcial e continua com os outros lotes. Ao final, `uv run main.py trusted` retorna código `1` se algum lote falhou. Uma retentativa executa o mesmo fluxo e reutiliza a regra de pular os Parquets já existentes.

## Acesso, retenção e exclusão

As permissões de acesso, os prazos de retenção e o tratamento de pedidos de exclusão estão a definir.
