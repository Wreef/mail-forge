-- Camada Bronze: dados brutos dos e-mails coletados, sem transformação.
-- Cada linha representa exatamente um e-mail, como recebido pela Gmail API.

CREATE TABLE IF NOT EXISTS bronze.emails_raw (

    -- Identificação
    email_uid           VARCHAR(64) PRIMARY KEY,   -- SHA-256 do gmail_message_id (determinístico)
    gmail_message_id    VARCHAR(255) NOT NULL UNIQUE,
    gmail_thread_id     VARCHAR(255),

    -- Metadados do cabeçalho
    sender               VARCHAR(255) NOT NULL,
    recipient_to         JSONB,
    recipient_cc         JSONB,
    subject               TEXT,
    received_at          TIMESTAMPTZ NOT NULL,
    labels                JSONB,

    -- Corpo do e-mail (bruto, sem parsing)
    body_raw              TEXT,

    -- Preparação para anexos (tratamento completo fica para etapa futura)
    has_attachment        BOOLEAN NOT NULL DEFAULT FALSE,
    attachment_filenames  JSONB,

    -- Controle técnico / auditoria do pipeline
    ingested_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    airflow_run_id         VARCHAR(255),
    content_hash            VARCHAR(64) NOT NULL

);

-- Índice para acelerar buscas por data de recebimento (comum em pipelines incrementais)
CREATE INDEX IF NOT EXISTS idx_bronze_emails_received_at 
    ON bronze.emails_raw (received_at);
