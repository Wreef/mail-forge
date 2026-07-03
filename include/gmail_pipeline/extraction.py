"""
Módulo de extração: autenticação OAuth2 e extração de e-mails via Gmail API.
Contém apenas lógica reutilizável — sem execução direta (sem bloco __main__).
"""

import os
import base64
import hashlib
from email.utils import parsedate_to_datetime

from google_auth_oauthlib.flow import InstalledAppFlow
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build
import psycopg2.extras


CREDENTIALS_PATH = "/opt/airflow/include/credentials/credentials.json"
TOKEN_PATH = "/opt/airflow/include/credentials/token.json"
SCOPES = ["https://www.googleapis.com/auth/gmail.readonly"]

SUBJECT_FILTERS = [
    "Utilidade Pública",
    "Comprovação de Interrupção",
    "Cancelamento de Interrupção",
]


def autenticar():
    """Realiza o fluxo OAuth2 e retorna as credenciais autenticadas."""
    creds = None

    if os.path.exists(TOKEN_PATH):
        creds = Credentials.from_authorized_user_file(TOKEN_PATH, SCOPES)

    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            from google.auth.transport.requests import Request
            creds.refresh(Request())
        else:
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


def processar_mensagem(service, msg_id: str, airflow_run_id: str = None) -> dict:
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
        "airflow_run_id": airflow_run_id,
        "content_hash": content_hash,
    }


def buscar_e_processar_emails(airflow_run_id: str = None) -> list:
    """Função de alto nível: autentica, busca e processa todos os e-mails que batem com os filtros."""
    credenciais = autenticar()
    service = build("gmail", "v1", credentials=credenciais)

    query = " OR ".join([f'subject:"{filtro}"' for filtro in SUBJECT_FILTERS])
    todos_ids = listar_todos_ids(service, query)

    resultados = []
    for msg_id in todos_ids:
        dados = processar_mensagem(service, msg_id, airflow_run_id=airflow_run_id)
        resultados.append(dados)

    return resultados