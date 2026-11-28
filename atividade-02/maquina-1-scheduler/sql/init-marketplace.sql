-- Banco de destino da Atividade 02 (dados da FakeStore API).
-- Roda uma unica vez, na criacao do volume. Sem chaves estrangeiras entre
-- entidades: cada carga e independente e pode ser reexecutada (upsert).

CREATE TABLE IF NOT EXISTS usuarios (
    id          integer PRIMARY KEY,
    email       text,
    username    text,
    nome        text,
    sobrenome   text,
    telefone    text,
    cidade      text,
    rua         text,
    numero      integer,
    cep         text,
    latitude    numeric,
    longitude   numeric,
    coletado_em timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS produtos (
    id          integer PRIMARY KEY,
    titulo      text,
    preco       numeric(10,2),
    descricao   text,
    categoria   text,
    imagem_url  text,
    nota        numeric,
    avaliacoes  integer,
    coletado_em timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS carrinhos (
    id          integer PRIMARY KEY,
    usuario_id  integer,
    data        timestamptz,
    coletado_em timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS carrinho_itens (
    carrinho_id integer NOT NULL,
    produto_id  integer NOT NULL,
    quantidade  integer,
    PRIMARY KEY (carrinho_id, produto_id)
);
