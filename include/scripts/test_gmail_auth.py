"""
Script de teste: autenticação OAuth2, busca/extração de e-mail na Gmail API
e gravação na tabela bronze.emails_raw.
Objetivo: validar todo o fluxo de ponta a ponta antes de integrar essa
lógica a um DAG do Airflow.
"""

import os
import base64
import hashlib
from email.utils import parsedate_to_datetime

import psycopg2
import psycopg2.extras
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build


CREDENTIALS_PATH = "include/credentials/credentials.json"
TOKEN_PATH = "include/credentials/token.json"
SCOPES = ["https://www.googleapis.com/auth/gmail.readonly"]
SUBJECT_FILTERS = [
    "Utilidade Pública",
    "Comprovação de Interrupção",
    "Cancelamento de Interrupção",
]

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "dbname": "mailforge",
    "user": "mailforge",
    "password": "mailforge_dev_pw",
}


def autenticar():
    """Realiza o fluxo OAuth2 e retorna as credenciais autenticadas."""
    creds = None

    if os.path.exists(TOKEN_PATH):
        from google.oauth2.credentials import Credentials
        creds = Credentials.from_authorized_user_file(TOKEN_PATH, SCOPES)

    if not creds or not creds.valid:
        flow = InstalledAppFlow.from_client_secrets_file(CREDENTIALS_PATH, SCOPES)
        creds = flow.run_local_server(port=8081)

        with open(TOKEN_PATH, "w") as token_file:
            token_file.write(creds.to_json())

    return creds


def extrair_corpo(payload):
    """Extrai o corpo em texto puro de uma mensagem do Gmail, lidando com estrutura multipart."""
    if "parts" in payload:
        for part in payload["parts"]:
            if part["mimeType"] == "text/plain":
                data = part["body"].get("data")
                if data:
                    return base64.urlsafe_b64decode(data).decode("utf-8")
            if "parts" in part:
                resultado = extrair_corpo(part)
                if resultado:
                    return resultado
    else:
        data = payload["body"].get("data")
        if data:
            return base64.urlsafe_b64decode(data).decode("utf-8")
    return None


def gerar_email_uid(gmail_message_id: str) -> str:
    """Gera um ID determinístico (SHA-256) a partir do Message-ID do Gmail."""
    return hashlib.sha256(gmail_message_id.encode("utf-8")).hexdigest()


def gerar_content_hash(corpo: str) -> str:
    """Gera um hash SHA-256 do corpo do e-mail, para detectar alterações futuras."""
    return hashlib.sha256(corpo.encode("utf-8")).hexdigest()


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
        ON CONFLICT (gmail_message_id) DO NOTHING;
    """
    with conn.cursor() as cur:
        cur.execute(query, dados)
    conn.commit()

def processar_mensagem(service, msg_id: str) -> dict:
    """Busca uma mensagem completa na Gmail API e monta o dicionário pronto para inserção."""
    mensagem_completa = service.users().messages().get(userId="me", id=msg_id, format="full").execute()

    headers = mensagem_completa["payload"]["headers"]
    header_dict = {h["name"]: h["value"] for h in headers}

    corpo = extrair_corpo(mensagem_completa["payload"]) or ""

    message_id_header = header_dict.get("Message-ID", "")
    email_uid = gerar_email_uid(message_id_header)
    content_hash = gerar_content_hash(corpo)
    received_at = parsedate_to_datetime(header_dict.get("Date"))

    return {
        "email_uid": email_uid,
        "gmail_message_id": message_id_header,
        "gmail_thread_id": mensagem_completa["threadId"],
        "sender": header_dict.get("From"),
        "recipient_to": psycopg2.extras.Json([header_dict.get("To")]),
        "recipient_cc": psycopg2.extras.Json([header_dict.get("Cc")] if header_dict.get("Cc") else []),
        "subject": header_dict.get("Subject"),
        "received_at": received_at,
        "labels": psycopg2.extras.Json(mensagem_completa.get("labelIds", [])),
        "body_raw": corpo,
        "has_attachment": False,
        "attachment_filenames": psycopg2.extras.Json([]),
        "airflow_run_id": "teste_manual",
        "content_hash": content_hash,
    }


def listar_todos_ids(service, query: str) -> list:
    """Busca todos os IDs de mensagens que batem com a query, lidando com paginação."""
    ids = []
    page_token = None

    while True:
        resultado = service.users().messages().list(
            userId="me", q=query, pageToken=page_token
        ).execute()

        ids.extend([m["id"] for m in resultado.get("messages", [])])
        page_token = resultado.get("nextPageToken")

        if not page_token:
            break

    return ids

if __name__ == "__main__":
    credenciais = autenticar()
    service = build("gmail", "v1", credentials=credenciais)

    query = "(" + " OR ".join([f'subject:"{filtro}"' for filtro in SUBJECT_FILTERS]) + ")"
    todos_ids = listar_todos_ids(service, query)

    print(f"Total de e-mails encontrados: {len(todos_ids)}\n")

    conn = conectar_banco()
    inseridos = 0
    ja_existentes = 0

    for msg_id in todos_ids:
        dados = processar_mensagem(service, msg_id)

        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM bronze.emails_raw WHERE gmail_message_id = %s",
                (dados["gmail_message_id"],)
            )
            ja_existia = cur.fetchone() is not None

        inserir_bronze(conn, dados)

        if ja_existia:
            ja_existentes += 1
            print(f"[JÁ EXISTIA] {dados['subject']} — {dados['sender']}")
        else:
            inseridos += 1
            print(f"[NOVO] {dados['subject']} — {dados['sender']}")

    conn.close()

    print(f"\nResumo: {inseridos} novo(s) inserido(s), {ja_existentes} já existente(s).")