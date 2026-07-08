-- Camada Prata: corpo do e-mail estruturado em colunas, a partir do body_raw da Bronze.
-- Um registro por e-mail (relação 1:1 com bronze.emails_raw via email_uid).
-- Cobre os 3 tipos de e-mail (CADASTRO, COMPROVACAO, CANCELAMENTO), com colunas
-- nulas quando não se aplicam ao tipo.

CREATE TABLE IF NOT EXISTS silver.emails_parsed (

    -- Identificação (herdada da Bronze)
    email_uid               VARCHAR(64) PRIMARY KEY
                             REFERENCES bronze.emails_raw(email_uid),

    -- Classificação do e-mail
    tipo_email               VARCHAR(20) NOT NULL
                              CHECK (tipo_email IN ('CADASTRO', 'COMPROVACAO', 'CANCELAMENTO')),
    prestadora_informada      TEXT,  -- texto livre após ":" no assunto (ex: "BRK Ambiental RMM")

    -- Chave de reconciliação (protocolo GERADO POR NÓS, citado de volta pela concessionária)
    -- Só populado para COMPROVACAO e CANCELAMENTO. Sempre NULL para CADASTRO.
    protocolo                 VARCHAR(50),

    -- Campos comuns aos 3 tipos
    municipio                 TEXT,
    tipo_interrupcao           VARCHAR(20),  -- Emergencial / Programada

    -- Campos exclusivos do CADASTRO
    comunicacao                 TEXT,
    natureza                    TEXT,
    estrutura                   TEXT,
    latitude                    NUMERIC(10, 7),
    longitude                   NUMERIC(10, 7),
    areas_afetadas               TEXT,
    data_inicial_interrupcao     DATE,
    hora_interrupcao              TIME,
    data_prevista_termino          DATE,
    hora_prevista_termino           TIME,
    obs                              TEXT,
    responsavel                     TEXT,

    -- Campo exclusivo do CANCELAMENTO
    motivo_cancelamento              TEXT,

    -- Controle de qualidade do parsing
    parsing_status                   VARCHAR(20) NOT NULL DEFAULT 'sucesso'
                                      CHECK (parsing_status IN ('sucesso', 'parcial', 'erro')),
    parsing_errors                    JSONB,

    -- Controle técnico
    silver_processed_at                TIMESTAMPTZ NOT NULL DEFAULT now()

);

-- Índice para acelerar a reconciliação da camada Ouro (buscar pelo protocolo citado)
CREATE INDEX IF NOT EXISTS idx_silver_protocolo
    ON silver.emails_parsed (protocolo)
    WHERE protocolo IS NOT NULL;

-- Índice para consultas futuras por tipo de e-mail
CREATE INDEX IF NOT EXISTS idx_silver_tipo_email
    ON silver.emails_parsed (tipo_email);