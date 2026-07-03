"""
DAG: Coleta de e-mails da Gmail API e carga na camada Bronze.

Este DAG busca e-mails que batem com os padrões de assunto configurados
(Utilidade Pública, Comprovação de Interrupção, Cancelamento de Interrupção),
extrai seus dados brutos e insere na tabela bronze.emails_raw, de forma
idempotente (e-mails já coletados não geram duplicata).
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from include.gmail_pipeline.extraction import buscar_e_processar_emails
from include.gmail_pipeline.loader import inserir_lote


default_args = {
    "owner": "wallef",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def task_extrair_e_carregar(**context):
    """
    Task única que orquestra extração + carga.
    (Futuramente pode ser dividida em duas tasks separadas, se fizer sentido
    isolar melhor as responsabilidades e permitir reprocessamento independente.)
    """
    run_id = context["run_id"]

    registros = buscar_e_processar_emails(airflow_run_id=run_id)
    print(f"Total de e-mails encontrados na busca: {len(registros)}")

    resumo = inserir_lote(registros)
    print(f"Resumo da carga: {resumo['inseridos']} novo(s), "
          f"{resumo['ja_existentes']} já existente(s), "
          f"{resumo['total']} processado(s) no total.")


with DAG(
    dag_id="gmail_bronze_collector",
    description="Coleta e-mails de interrupção de serviços e carrega na camada Bronze",
    default_args=default_args,
    start_date=datetime(2026, 7, 1),
    schedule_interval=timedelta(minutes=10),  # ⚠️ TESTE: trocar para timedelta(hours=1) em produção
    catchup=False,
    max_active_runs=1,
    tags=["mail-forge", "bronze", "gmail"],
) as dag:

    extrair_e_carregar = PythonOperator(
        task_id="extrair_e_carregar_emails",
        python_callable=task_extrair_e_carregar,
    )