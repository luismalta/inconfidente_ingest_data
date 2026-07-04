#!/usr/bin/env python3
"""
Ingest downloaded transparency portal JSON files into PostgreSQL (star schema).

Usage:
    uv run ingest_transparencia.py [--exercicio 2025] [--municipio tiradentes]
    uv run ingest_transparencia.py --db-url "postgresql://admin:admin@localhost:5432/transparencia"
"""

import argparse
import hashlib
import json
import logging
import os
from pathlib import Path

import psycopg2
import psycopg2.extras

BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data"
LOG_FILE = BASE_DIR / "ingest.log"

DEFAULT_DB_URL = "postgresql://admin:admin@localhost:5432/transparencia"

MUNICIPIO_NAMES: dict[str, str] = {
    "alfredovasconcelos":     "Alfredo Vasconcelos",
    "barroso":                "Barroso",
    "capelanova":             "Capela Nova",
    "caranaiba":              "Caranaíba",
    "carandai":               "Carandaí",
    "carrancas":              "Carrancas",
    "cbm":                    "Conceição da Barra de Minas",
    "coronelxavierchaves":    "Coronel Xavier Chaves",
    "desterrodeentrerios":    "Desterro de Entre Rios",
    "doresdecampos":          "Dores de Campos",
    "ijaci":                  "Ijaci",
    "ingai":                  "Ingaí",
    "itumirim":               "Itumirim",
    "itutinga":               "Itutinga",
    "lagoadourada":           "Lagoa Dourada",
    "luminarias":             "Luminárias",
    "madrededeusdeminas":     "Madre de Deus de Minas",
    "municipioantoniocarlos": "Antônio Carlos",
    "nazareno":               "Nazareno",
    "piedadedoriogrande":     "Piedade do Rio Grande",
    "prados":                 "Prados",
    "resendecosta":           "Resende Costa",
    "ressaquinha":            "Ressaquinha",
    "ritapolis":              "Ritápolis",
    "santabarbaradotugurio":  "Santa Bárbara do Tugúrio",
    "santacruzdeminas":       "Santa Cruz de Minas",
    "saojoaodelrei":          "São João del Rei",
    "saotiago":               "São Tiago",
    "tiradentes":             "Tiradentes",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _load(path: Path) -> dict | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception as exc:
        log.warning("could not read %s: %s", path, exc)
        return None


def _resultado(data: dict, *keys: str) -> list:
    """Extract the result list from the standard API envelope."""
    resultado = data.get("resultado", {})
    for key in keys:
        if key in resultado:
            val = resultado[key]
            if isinstance(val, list):
                return val
    return []


def _parse_date(val: str | None) -> str | None:
    if not val or not val.strip():
        return None
    return val.strip()


def _parse_decimal(val) -> float | None:
    if val is None:
        return None
    try:
        return float(str(val).replace(",", "."))
    except (ValueError, TypeError):
        return None


def _jsonb(val) -> str | None:
    if val is None:
        return None
    return json.dumps(val, ensure_ascii=False)


def _nat_key_id(*parts) -> int:
    key = "|".join("" if p is None else str(p) for p in parts)
    digest = hashlib.sha256(key.encode()).digest()
    return int.from_bytes(digest[:8], "big") & 0x7FFFFFFFFFFFFFFF


def _bulk_insert(cur, table: str, cols: list[str], rows: list[tuple], conflict_cols: list[str]) -> int:
    if not rows:
        return 0
    placeholders = ", ".join(["%s"] * len(cols))
    col_list = ", ".join(cols)
    conflict = ", ".join(conflict_cols)
    sql = (
        f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) "
        f"ON CONFLICT ({conflict}) DO NOTHING"
    )
    psycopg2.extras.execute_batch(cur, sql, rows, page_size=500)
    return len(rows)


# ---------------------------------------------------------------------------
# Schema DDL
# ---------------------------------------------------------------------------

SCHEMA_SQL = """
-- Fact tables
CREATE TABLE IF NOT EXISTS fato_despesa (
    id                      BIGINT PRIMARY KEY,
    municipio               TEXT NOT NULL,
    exercicio               INTEGER NOT NULL,
    unidade_gestora_id      TEXT NOT NULL,
    empenho                 TEXT,
    tipo                    TEXT,
    data_do_empenho         DATE,
    data_de_liquidacao      DATE,
    data_de_pagamento       DATE,
    unidade                 TEXT,
    funcao                  TEXT,
    subfuncao               TEXT,
    programa                TEXT,
    projeto_atividade       TEXT,
    categoria_economica     TEXT,
    fonte_de_recurso        TEXT,
    co_tce                  TEXT,
    co_aux                  TEXT,
    valor                   NUMERIC(15,2),
    credor                  TEXT,
    cargo                   TEXT,
    historico               TEXT,
    licitacao               TEXT,
    modalidade              TEXT,
    requisicao_de_compra    TEXT,
    UNIQUE (municipio, exercicio, unidade_gestora_id, empenho)
);

CREATE TABLE IF NOT EXISTS fato_receita (
    id                  BIGSERIAL PRIMARY KEY,
    municipio           TEXT NOT NULL,
    exercicio           INTEGER NOT NULL,
    unidade_gestora_id  TEXT NOT NULL,
    data                DATE,
    tipo_de_minuta      TEXT,
    id_receita          TEXT,
    nome                TEXT,
    fonte_de_recursos   TEXT,
    co_tce              TEXT,
    co_aux              TEXT,
    historico           TEXT,
    valor               NUMERIC(15,2),
    UNIQUE (municipio, exercicio, unidade_gestora_id, id_receita)
);

CREATE TABLE IF NOT EXISTS fato_lancamento (
    id                  BIGSERIAL PRIMARY KEY,
    municipio           TEXT NOT NULL,
    exercicio           INTEGER NOT NULL,
    unidade_gestora_id  TEXT NOT NULL,
    data                DATE,
    numero              TEXT,
    cheque              TEXT,
    receita_ou_despesa  TEXT,
    descricao           TEXT,
    deposito            NUMERIC(15,2),
    retirada            NUMERIC(15,2),
    saldo               NUMERIC(15,2),
    UNIQUE (municipio, exercicio, unidade_gestora_id, data, numero)
);

CREATE TABLE IF NOT EXISTS fato_licitacao (
    id                  BIGSERIAL PRIMARY KEY,
    municipio           TEXT NOT NULL,
    exercicio           INTEGER NOT NULL,
    unidade_gestora_id  TEXT NOT NULL,
    numero_do_processo  TEXT,
    modalidade          TEXT,
    tipo                TEXT,
    objeto              TEXT,
    valor               NUMERIC(15,2),
    situacao            TEXT,
    data_abertura       DATE,
    data_edital         DATE,
    data_homologacao    DATE,
    data_julgamento     DATE,
    data_adjudicacao    DATE,
    data_publicacao     DATE,
    data_aditivo        DATE,
    prazo_de_execucao   TEXT,
    UNIQUE (municipio, exercicio, unidade_gestora_id, numero_do_processo)
);

CREATE TABLE IF NOT EXISTS fato_orcamento_despesa (
    id                              BIGSERIAL PRIMARY KEY,
    municipio                       TEXT NOT NULL,
    exercicio                       INTEGER NOT NULL,
    ficha                           TEXT,
    unidade_orcamentaria            TEXT,
    funcao                          TEXT,
    subfuncao                       TEXT,
    programa                        TEXT,
    projeto                         TEXT,
    conta                           TEXT,
    valor_orcado                    NUMERIC(15,2),
    valor_suplementado_ou_anulado   NUMERIC(15,2),
    valor_atualizado                NUMERIC(15,2),
    saldo_atual                     NUMERIC(15,2),
    UNIQUE (municipio, exercicio, ficha)
);

CREATE TABLE IF NOT EXISTS fato_orcamento_receita (
    id                  BIGSERIAL PRIMARY KEY,
    municipio           TEXT NOT NULL,
    exercicio           INTEGER NOT NULL,
    codigo_da_receita   TEXT,
    nome_receita        TEXT,
    tipo_de_conta       TEXT,
    valor               NUMERIC(15,2),
    UNIQUE (municipio, exercicio, codigo_da_receita)
);

-- Unidades Gestoras dimension
CREATE TABLE IF NOT EXISTS dim_unidade_gestora (
    municipio   TEXT NOT NULL,
    exercicio   INTEGER NOT NULL,
    id          TEXT NOT NULL,
    nome        TEXT,
    PRIMARY KEY (municipio, exercicio, id)
);

-- Dimension tables derived from JSONB arrays in fact tables

CREATE TABLE IF NOT EXISTS dim_nota_fiscal (
    fato_despesa_id             BIGINT NOT NULL,
    seq                         INTEGER NOT NULL,
    codigo                      TEXT,
    nota_fiscal                 TEXT,
    serie                       TEXT,
    emissao                     DATE,
    vencimento                  DATE,
    autorizacao_para_impressao  TEXT,
    tipo                        INTEGER,
    chave_de_acesso             TEXT,
    PRIMARY KEY (fato_despesa_id, seq)
);

CREATE TABLE IF NOT EXISTS dim_item_despesa (
    fato_despesa_id BIGINT NOT NULL,
    seq             INTEGER NOT NULL,
    item            TEXT,
    especificacao   TEXT,
    complemento     TEXT,
    marca           TEXT,
    quantidade      NUMERIC(15,4),
    valor_unitario  NUMERIC(15,4),
    total           NUMERIC(15,2),
    PRIMARY KEY (fato_despesa_id, seq)
);

CREATE TABLE IF NOT EXISTS dim_empenho_subempenho (
    fato_despesa_id BIGINT NOT NULL,
    seq             INTEGER NOT NULL,
    credor          TEXT,
    empenho_numero  TEXT,
    tipo            TEXT,
    data_empenho    DATE,
    valor_empenhado NUMERIC(15,2),
    data_liquidacao DATE,
    valor_liquidado NUMERIC(15,2),
    data_pagamento  DATE,
    valor_pago      NUMERIC(15,2),
    PRIMARY KEY (fato_despesa_id, seq)
);

CREATE TABLE IF NOT EXISTS dim_item_licitacao (
    fato_licitacao_id       BIGINT NOT NULL,
    seq                     INTEGER NOT NULL,
    codigo_do_produto       TEXT,
    produto                 TEXT,
    complemento             TEXT,
    vencedor                TEXT,
    fonte_de_recursos       TEXT,
    valor_unitario          NUMERIC(15,4),
    quantidade              NUMERIC(15,4),
    unidade_de_medida       TEXT,
    valor_total             NUMERIC(15,2),
    porcentagem_de_desconto TEXT,
    PRIMARY KEY (fato_licitacao_id, seq)
);

CREATE TABLE IF NOT EXISTS dim_contrato (
    fato_licitacao_id   BIGINT NOT NULL,
    seq                 INTEGER NOT NULL,
    numero              TEXT,
    codigo              TEXT,
    objeto              TEXT,
    contratado          TEXT,
    cpf_ou_cnpj         TEXT,
    data_assinatura     DATE,
    data_publicacao     DATE,
    data_vigencia       DATE,
    valor_global        NUMERIC(15,2),
    itens_do_contrato   JSONB,
    PRIMARY KEY (fato_licitacao_id, seq)
);
"""

_MIGRATE_SQL = """
DO $$
BEGIN
    -- Rebuild fact tables if id is still BIGSERIAL (sequence default)
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'fato_despesa' AND column_name = 'id' AND column_default LIKE 'nextval%'
    ) THEN
        DROP TABLE IF EXISTS dim_nota_fiscal, dim_item_despesa, dim_empenho_subempenho;
        DROP TABLE IF EXISTS fato_despesa;
    END IF;
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'fato_licitacao' AND column_name = 'id' AND column_default LIKE 'nextval%'
    ) THEN
        DROP TABLE IF EXISTS dim_item_licitacao, dim_contrato;
        DROP TABLE IF EXISTS fato_licitacao;
    END IF;
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'fato_receita' AND column_name = 'id' AND column_default LIKE 'nextval%'
    ) THEN
        DROP TABLE IF EXISTS fato_receita;
    END IF;
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'fato_lancamento' AND column_name = 'id' AND column_default LIKE 'nextval%'
    ) THEN
        DROP TABLE IF EXISTS fato_lancamento;
    END IF;
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'fato_orcamento_despesa' AND column_name = 'id' AND column_default LIKE 'nextval%'
    ) THEN
        DROP TABLE IF EXISTS fato_orcamento_despesa;
    END IF;
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'fato_orcamento_receita' AND column_name = 'id' AND column_default LIKE 'nextval%'
    ) THEN
        DROP TABLE IF EXISTS fato_orcamento_receita;
    END IF;

    -- Drop legacy JSONB columns from fato_despesa
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'fato_despesa' AND column_name = 'notas_fiscais') THEN
        ALTER TABLE fato_despesa DROP COLUMN notas_fiscais;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'fato_despesa' AND column_name = 'itens_da_licitacao') THEN
        ALTER TABLE fato_despesa DROP COLUMN itens_da_licitacao;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'fato_despesa' AND column_name = 'empenho_e_subempenhos') THEN
        ALTER TABLE fato_despesa DROP COLUMN empenho_e_subempenhos;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'fato_despesa' AND column_name = 'detalhamento_das_diarias') THEN
        ALTER TABLE fato_despesa DROP COLUMN detalhamento_das_diarias;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'fato_despesa' AND column_name = 'descontos') THEN
        ALTER TABLE fato_despesa DROP COLUMN descontos;
    END IF;

    -- Drop legacy JSONB columns from fato_licitacao
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'fato_licitacao' AND column_name = 'itens_da_licitacao') THEN
        ALTER TABLE fato_licitacao DROP COLUMN itens_da_licitacao;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'fato_licitacao' AND column_name = 'contratos') THEN
        ALTER TABLE fato_licitacao DROP COLUMN contratos;
    END IF;

    -- Add UNIQUE constraint to fato_receita for idempotent inserts
    IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'fato_receita')
    AND NOT EXISTS (
        SELECT 1 FROM information_schema.table_constraints
        WHERE table_name = 'fato_receita' AND constraint_name = 'fato_receita_uk'
    ) THEN
        ALTER TABLE fato_receita ADD CONSTRAINT fato_receita_uk UNIQUE (municipio, exercicio, unidade_gestora_id, id_receita);
    END IF;

    -- Add UNIQUE constraint to fato_lancamento for idempotent inserts
    IF EXISTS (SELECT 1 FROM information_schema.tables WHERE table_name = 'fato_lancamento')
    AND NOT EXISTS (
        SELECT 1 FROM information_schema.table_constraints
        WHERE table_name = 'fato_lancamento' AND constraint_name = 'fato_lancamento_uk'
    ) THEN
        ALTER TABLE fato_lancamento ADD CONSTRAINT fato_lancamento_uk UNIQUE (municipio, exercicio, unidade_gestora_id, data, numero);
    END IF;

    -- Rebuild child tables with surrogate FK if they still use composite natural key
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'dim_nota_fiscal' AND column_name = 'municipio') THEN
        DROP TABLE dim_nota_fiscal;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'dim_item_despesa' AND column_name = 'municipio') THEN
        DROP TABLE dim_item_despesa;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'dim_empenho_subempenho' AND column_name = 'municipio') THEN
        DROP TABLE dim_empenho_subempenho;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'dim_item_licitacao' AND column_name = 'municipio') THEN
        DROP TABLE dim_item_licitacao;
    END IF;
    IF EXISTS (SELECT 1 FROM information_schema.columns WHERE table_name = 'dim_contrato' AND column_name = 'municipio') THEN
        DROP TABLE dim_contrato;
    END IF;
END $$;
"""


def create_schema(conn) -> None:
    with conn.cursor() as cur:
        cur.execute(_MIGRATE_SQL)
        cur.execute(SCHEMA_SQL)
    conn.commit()
    log.info("Schema created/verified.")


# ---------------------------------------------------------------------------
# Fact loaders
# ---------------------------------------------------------------------------

def load_fato_despesa(cur, municipio: str, exercicio: int, ug_id: str, ug_dir: Path) -> None:
    data = _load(ug_dir / "despesa.json")
    if not data:
        return
    despesas = _resultado(data, "despesas")

    fact_rows = []
    nota_rows: list[tuple] = []
    item_rows: list[tuple] = []
    subempenho_rows: list[tuple] = []

    for d in despesas:
        if not isinstance(d, dict):
            continue
        dp = d.get("dadosPrincipais", {})
        if not isinstance(dp, dict):
            continue
        empenho = str(dp.get("empenho") or "").strip() or None
        despesa_id = _nat_key_id(municipio, exercicio, ug_id, empenho)

        fact_rows.append((
            despesa_id,
            municipio, exercicio, ug_id,
            empenho,
            dp.get("tipo"),
            _parse_date(dp.get("dataDoEmpenho")),
            _parse_date(dp.get("dataDeLiquidacao")),
            _parse_date(dp.get("dataDePagamento")),
            dp.get("unidade"),
            dp.get("funcao"),
            dp.get("subfuncao"),
            dp.get("programa"),
            dp.get("projetoAtividade"),
            dp.get("categoriaEconomica"),
            dp.get("fonteDeRecurso"),
            dp.get("coTce"),
            dp.get("coAux"),
            _parse_decimal(dp.get("valor")),
            dp.get("credor"),
            dp.get("cargo"),
            dp.get("historico"),
            dp.get("licitacao"),
            dp.get("modalidade"),
            dp.get("requisicaoDeCompra"),
        ))

        if not empenho:
            continue

        for seq, nf in enumerate(d.get("notasFiscais") or []):
            if not isinstance(nf, dict):
                continue
            nota_rows.append((
                despesa_id, seq,
                nf.get("codigo"),
                nf.get("notaFiscal"),
                nf.get("serie"),
                _parse_date(nf.get("emissao")),
                _parse_date(nf.get("vencimento")),
                nf.get("autorizacaoParaImpressao"),
                nf.get("tipo"),
                nf.get("chaveDeAcesso"),
            ))

        for seq, it in enumerate(d.get("itensDaLicitacao") or []):
            if not isinstance(it, dict):
                continue
            item_rows.append((
                despesa_id, seq,
                it.get("item"),
                it.get("especificacao"),
                it.get("complemento"),
                it.get("marca"),
                _parse_decimal(it.get("quantidade")),
                _parse_decimal(it.get("valorUnitario")),
                _parse_decimal(it.get("total")),
            ))

        for seq, se in enumerate(d.get("empenhoESubempenhos") or []):
            if not isinstance(se, dict):
                continue
            subempenho_rows.append((
                despesa_id, seq,
                se.get("credor"),
                se.get("empenho"),
                se.get("tipo"),
                _parse_date(se.get("dataEmpenho")),
                _parse_decimal(se.get("valorEmpenhado")),
                _parse_date(se.get("dataLiquidacao")),
                _parse_decimal(se.get("valorLiquidado")),
                _parse_date(se.get("dataPagamento")),
                _parse_decimal(se.get("valorPago")),
            ))

    _bulk_insert(cur, "fato_despesa",
                 ["id", "municipio", "exercicio", "unidade_gestora_id",
                  "empenho", "tipo", "data_do_empenho", "data_de_liquidacao", "data_de_pagamento",
                  "unidade", "funcao", "subfuncao", "programa", "projeto_atividade",
                  "categoria_economica", "fonte_de_recurso", "co_tce", "co_aux",
                  "valor", "credor", "cargo", "historico", "licitacao", "modalidade",
                  "requisicao_de_compra"],
                 fact_rows, ["id"])

    _bulk_insert(cur, "dim_nota_fiscal",
                 ["fato_despesa_id", "seq", "codigo", "nota_fiscal", "serie", "emissao",
                  "vencimento", "autorizacao_para_impressao", "tipo", "chave_de_acesso"],
                 nota_rows, ["fato_despesa_id", "seq"])

    _bulk_insert(cur, "dim_item_despesa",
                 ["fato_despesa_id", "seq", "item", "especificacao", "complemento", "marca",
                  "quantidade", "valor_unitario", "total"],
                 item_rows, ["fato_despesa_id", "seq"])

    _bulk_insert(cur, "dim_empenho_subempenho",
                 ["fato_despesa_id", "seq", "credor", "empenho_numero", "tipo", "data_empenho",
                  "valor_empenhado", "data_liquidacao", "valor_liquidado", "data_pagamento", "valor_pago"],
                 subempenho_rows, ["fato_despesa_id", "seq"])

    log.info(
        "[%s] fato_despesa ug_%s: %d despesas, %d notas_fiscais, %d itens, %d subempenhos",
        municipio, ug_id, len(fact_rows), len(nota_rows), len(item_rows), len(subempenho_rows),
    )


def load_fato_receita(cur, municipio: str, exercicio: int, ug_id: str, ug_dir: Path) -> None:
    data = _load(ug_dir / "receita.json")
    if not data:
        return
    items = _resultado(data, "receitas")
    rows = []
    for item in items:
        if not isinstance(item, dict):
            continue
        id_receita = str(item.get("id") or "")
        rows.append((
            _nat_key_id(municipio, exercicio, ug_id, id_receita),
            municipio, exercicio, ug_id,
            _parse_date(item.get("data")),
            item.get("tipoDeMinuta"),
            id_receita,
            item.get("nome"),
            item.get("fonteDeRecursos"),
            item.get("coTce"),
            item.get("coAux"),
            item.get("historico"),
            _parse_decimal(item.get("valor")),
        ))

    cols = [
        "id", "municipio", "exercicio", "unidade_gestora_id",
        "data", "tipo_de_minuta", "id_receita", "nome",
        "fonte_de_recursos", "co_tce", "co_aux", "historico", "valor",
    ]
    _bulk_insert(cur, "fato_receita", cols, rows, ["id"])
    log.info("[%s] fato_receita ug_%s: %d rows", municipio, ug_id, len(rows))


def load_fato_lancamento(cur, municipio: str, exercicio: int, ug_id: str, ug_dir: Path) -> None:
    data = _load(ug_dir / "livro_de_lancamentos.json")
    if not data:
        return
    items = _resultado(data, "livroDeLancamentos", "livro_de_lancamentos")
    rows = []
    for item in items:
        if not isinstance(item, dict):
            continue
        data_val = _parse_date(item.get("data"))
        numero = item.get("numero")
        rows.append((
            _nat_key_id(municipio, exercicio, ug_id, data_val, numero),
            municipio, exercicio, ug_id,
            data_val,
            numero,
            item.get("cheque"),
            item.get("receitaOuDespesa"),
            item.get("descricao"),
            _parse_decimal(item.get("deposito")),
            _parse_decimal(item.get("retirada")),
            _parse_decimal(item.get("saldo")),
        ))

    cols = [
        "id", "municipio", "exercicio", "unidade_gestora_id",
        "data", "numero", "cheque", "receita_ou_despesa", "descricao",
        "deposito", "retirada", "saldo",
    ]
    _bulk_insert(cur, "fato_lancamento", cols, rows, ["id"])
    log.info("[%s] fato_lancamento ug_%s: %d rows", municipio, ug_id, len(rows))


def load_fato_licitacao(cur, municipio: str, exercicio: int, ug_id: str, ug_dir: Path) -> None:
    data = _load(ug_dir / "licitacoes.json")
    if not data:
        return
    items = _resultado(data, "licitacoes")

    fact_rows = []
    item_rows: list[tuple] = []
    contrato_rows: list[tuple] = []

    for item in items:
        if not isinstance(item, dict):
            continue
        datas = item.get("datas", {}) or {}
        numero_do_processo = item.get("numeroDoProcesso")
        licitacao_id = _nat_key_id(municipio, exercicio, ug_id, numero_do_processo)

        fact_rows.append((
            licitacao_id,
            municipio, exercicio, ug_id,
            numero_do_processo,
            item.get("modalidade"),
            item.get("tipo"),
            item.get("objeto"),
            _parse_decimal(item.get("valor")),
            item.get("situacao"),
            _parse_date(datas.get("abertura")),
            _parse_date(datas.get("edital")),
            _parse_date(datas.get("homologacao")),
            _parse_date(datas.get("julgamento")),
            _parse_date(datas.get("adjudicacao")),
            _parse_date(datas.get("publicacao")),
            _parse_date(datas.get("aditivo")),
            datas.get("prazoDeExecucao"),
        ))

        if not numero_do_processo:
            continue

        for seq, it in enumerate(item.get("itensDaLicitacao") or []):
            if not isinstance(it, dict):
                continue
            item_rows.append((
                licitacao_id, seq,
                it.get("codigoDoProduto"),
                it.get("produto"),
                it.get("complemento"),
                it.get("vencedor"),
                it.get("fonteDeRecursos"),
                _parse_decimal(it.get("valorUnitario")),
                _parse_decimal(it.get("quantidade")),
                it.get("unidadeDeMedida"),
                _parse_decimal(it.get("valorTotal")),
                it.get("porcentagemDeDesconto"),
            ))

        for seq, ct in enumerate(item.get("contratos") or []):
            if not isinstance(ct, dict):
                continue
            ct_datas = ct.get("datas", {}) or {}
            contrato_rows.append((
                licitacao_id, seq,
                ct.get("numero"),
                ct.get("codigo"),
                ct.get("objeto"),
                ct.get("contratado"),
                ct.get("cpfOuCnpj"),
                _parse_date(ct_datas.get("assinatura")),
                _parse_date(ct_datas.get("publicacao")),
                _parse_date(ct_datas.get("vigencia")),
                _parse_decimal(ct.get("valorGlobal")),
                _jsonb(ct.get("itensDoContrato")),
            ))

    _bulk_insert(cur, "fato_licitacao",
                 ["id", "municipio", "exercicio", "unidade_gestora_id",
                  "numero_do_processo", "modalidade", "tipo", "objeto", "valor", "situacao",
                  "data_abertura", "data_edital", "data_homologacao", "data_julgamento",
                  "data_adjudicacao", "data_publicacao", "data_aditivo", "prazo_de_execucao"],
                 fact_rows, ["id"])

    _bulk_insert(cur, "dim_item_licitacao",
                 ["fato_licitacao_id", "seq", "codigo_do_produto", "produto", "complemento",
                  "vencedor", "fonte_de_recursos", "valor_unitario", "quantidade",
                  "unidade_de_medida", "valor_total", "porcentagem_de_desconto"],
                 item_rows, ["fato_licitacao_id", "seq"])

    _bulk_insert(cur, "dim_contrato",
                 ["fato_licitacao_id", "seq", "numero", "codigo", "objeto", "contratado",
                  "cpf_ou_cnpj", "data_assinatura", "data_publicacao", "data_vigencia",
                  "valor_global", "itens_do_contrato"],
                 contrato_rows, ["fato_licitacao_id", "seq"])

    log.info(
        "[%s] fato_licitacao ug_%s: %d licitacoes, %d itens, %d contratos",
        municipio, ug_id, len(fact_rows), len(item_rows), len(contrato_rows),
    )


def load_dim_unidades_gestoras(cur, municipio: str, exercicio: int, mun_dir: Path) -> None:
    data = _load(mun_dir / "unidades_gestoras.json")
    if not data:
        return
    items = _resultado(data, "unidadesGestoras")
    rows = [(municipio, exercicio, str(it["id"]), it.get("nome")) for it in items if isinstance(it, dict) and it.get("id")]
    _bulk_insert(cur, "dim_unidade_gestora", ["municipio", "exercicio", "id", "nome"], rows,
                 ["municipio", "exercicio", "id"])
    log.info("[%s] dim_unidade_gestora: %d rows", municipio, len(rows))


def load_fato_orcamento_despesa(cur, municipio: str, exercicio: int, mun_dir: Path) -> None:
    data = _load(mun_dir / "orcamento_anual_de_despesa.json")
    if not data:
        return
    items = _resultado(data, "orcamentoAnualDeDespesa", "orcamento_anual_de_despesa")
    rows = []
    for item in items:
        if not isinstance(item, dict):
            continue
        ficha = str(item.get("ficha") or "")
        rows.append((
            _nat_key_id(municipio, exercicio, ficha),
            municipio, exercicio,
            ficha,
            item.get("unidadeOrcamentaria"),
            item.get("funcao"),
            item.get("subfuncao"),
            item.get("programa"),
            item.get("projeto"),
            item.get("conta"),
            _parse_decimal(item.get("valorOrcado")),
            _parse_decimal(item.get("valorSuplementadoOuAnulado")),
            _parse_decimal(item.get("valorAtualizado")),
            _parse_decimal(item.get("saldoAtual")),
        ))

    cols = [
        "id", "municipio", "exercicio", "ficha",
        "unidade_orcamentaria", "funcao", "subfuncao", "programa", "projeto", "conta",
        "valor_orcado", "valor_suplementado_ou_anulado", "valor_atualizado", "saldo_atual",
    ]
    _bulk_insert(cur, "fato_orcamento_despesa", cols, rows, ["id"])
    log.info("[%s] fato_orcamento_despesa: %d rows", municipio, len(rows))


def load_fato_orcamento_receita(cur, municipio: str, exercicio: int, mun_dir: Path) -> None:
    data = _load(mun_dir / "orcamento_anual_de_receita.json")
    if not data:
        return
    items = _resultado(data, "orcamentoAnualDeReceita", "orcamento_anual_de_receita")
    rows = []
    for item in items:
        if not isinstance(item, dict):
            continue
        codigo = item.get("codigoDaReceita")
        rows.append((
            _nat_key_id(municipio, exercicio, codigo),
            municipio, exercicio,
            codigo,
            item.get("nomeReceita"),
            item.get("tipoDeContaDaReceita"),
            _parse_decimal(item.get("valor")),
        ))

    cols = [
        "id", "municipio", "exercicio",
        "codigo_da_receita", "nome_receita", "tipo_de_conta", "valor",
    ]
    _bulk_insert(cur, "fato_orcamento_receita", cols, rows, ["id"])
    log.info("[%s] fato_orcamento_receita: %d rows", municipio, len(rows))


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------

def ingest_municipio(conn, slug: str, exercicio: int) -> None:
    mun_dir = DATA_DIR / slug / str(exercicio)
    if not mun_dir.exists():
        log.warning("[%s] directory not found: %s", slug, mun_dir)
        return

    municipio = MUNICIPIO_NAMES.get(slug, slug)
    log.info("[%s] starting ingestion (exercicio=%s)", municipio, exercicio)

    with conn.cursor() as cur:
        load_dim_unidades_gestoras(cur, municipio, exercicio, mun_dir)
        load_fato_orcamento_despesa(cur, municipio, exercicio, mun_dir)
        load_fato_orcamento_receita(cur, municipio, exercicio, mun_dir)

        ug_dirs = sorted(mun_dir.glob("ug_*"))
        log.info("[%s] found %d unidade_gestora directories", municipio, len(ug_dirs))

        for ug_dir in ug_dirs:
            ug_id = ug_dir.name.removeprefix("ug_")
            load_fato_despesa(cur, municipio, exercicio, ug_id, ug_dir)
            load_fato_receita(cur, municipio, exercicio, ug_id, ug_dir)
            load_fato_lancamento(cur, municipio, exercicio, ug_id, ug_dir)
            load_fato_licitacao(cur, municipio, exercicio, ug_id, ug_dir)

    conn.commit()
    log.info("[%s] done", municipio)


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest transparency portal JSON into PostgreSQL")
    parser.add_argument("--exercicio", default="2025", help="Fiscal year (default: 2025)")
    parser.add_argument("--municipio", help="Ingest only this municipality (optional)")
    parser.add_argument(
        "--db-url",
        default=os.getenv("DATABASE_URL", DEFAULT_DB_URL),
        help=f"PostgreSQL connection URL (default: {DEFAULT_DB_URL})",
    )
    args = parser.parse_args()
    exercicio = int(args.exercicio)

    log.info("Connecting to %s", args.db_url)
    conn = psycopg2.connect(args.db_url)

    try:
        create_schema(conn)

        if args.municipio:
            municipios = [args.municipio]
        else:
            municipios = sorted(p.name for p in DATA_DIR.iterdir() if p.is_dir())

        log.info("Ingesting %d municipalities, exercicio=%s", len(municipios), exercicio)
        for municipio in municipios:
            try:
                ingest_municipio(conn, municipio, exercicio)
            except Exception as exc:
                log.error("Unhandled error for %s: %s", municipio, exc)
                conn.rollback()
    finally:
        conn.close()

    log.info("All done. Check %s for details.", LOG_FILE)


if __name__ == "__main__":
    main()
