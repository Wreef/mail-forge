"""
Módulo de carga: conexão e inserção de dados na tabela bronze.emails_raw.
"""

import psycopg2


DB_CONFIG = {
    "host": "postgres-data",
    "port": 5432,
    "dbname": "mailforge",
    "user": "mailforge",
    "password": "mailforge_dev_pw",
}


def conectar_banco():
    """Abre uma conexão com o Postgres de dados do pipeline."""
    return psycopg2.connect(**DB_CONFIG)


def inserir_bronze(conn, dados: dict):
    """Insere um registro na tabela bronze.emails_raw, ignorando duplicatas."""
    query = """
        INSERT INTO bronze.emails_raw (
            email_uid, gmail_message_id, gmail_thread_id,
            sender, recipient_to, recipient_cc, subject, received_at,
            labels, body_raw, has_attachment, attachment_filenames,
            airflow_run_id, content_hash
        ) VALUES (
            %(email_uid)s, %(gmail_message_id)s, %(gmail_thread_id)s,
            %(sender)s, %(recipient_to)s, %(recipient_cc)s, %(subject)s, %(received_at)s,
            %(labels)s, %(body_raw)s, %(has_attachment)s, %(attachment_filenames)s,
            %(airflow_run_id)s, %(content_hash)s
        )
        ON CONFLICT (gmail_message_id) DO NOTHING
        RETURNING email_uid;
    """
    with conn.cursor() as cur:
        cur.execute(query, dados)
        resultado = cur.fetchone()
    conn.commit()
    return resultado is not None  # True se inseriu, False se já existia (conflito)


def inserir_lote(registros: list) -> dict:
    """Insere uma lista de registros na Bronze, retornando um resumo da operação."""
    conn = conectar_banco()
    inseridos = 0
    ja_existentes = 0

    try:
        for dados in registros:
            foi_inserido = inserir_bronze(conn, dados)
            if foi_inserido:
                inseridos += 1
            else:
                ja_existentes += 1
    finally:
        conn.close()

    return {"inseridos": inseridos, "ja_existentes": ja_existentes, "total": len(registros)}