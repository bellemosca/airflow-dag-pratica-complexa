import pendulum
from datetime import timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

# from airflow.providers.postgres.hooks.postgres import PostgresHook  # Descomentar quando usar PostgreSQL real


# Argumentos padrão da DAG
default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": pendulum.today('UTC').add(days=-1),
    "email": ["airflow@example.com"],
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}


# Task Python: Imprimir uma mensagem
def imprimir_mensagem(**context):
    mensagem = "Iniciando a DAG complexa para atividade prática!"
    print(mensagem)
    # Envia a mensagem via XCom
    context["ti"].xcom_push(key="mensagem", value=mensagem)
    return mensagem


# Task Python: Receber mensagem via XCom
def receber_mensagem(**context):
    ti = context["ti"]
    mensagem = ti.xcom_pull(task_ids="task_imprimir_mensagem", key="mensagem")
    print(f"Mensagem recebida via XCom: {mensagem}")
    return mensagem


# Task Python: Consulta SQL usando PostgresHook
def consulta_sql(**context):
    # Nota: Esta task requer uma conexão PostgreSQL configurada no Airflow
    # Para fins de demonstração, vamos simular a consulta
    try:
        # Exemplo de consulta (comentado pois requer banco de dados real)
        # postgres_hook = PostgresHook(postgres_conn_id='postgres_default')
        # sql = "SELECT COUNT(*) FROM tabela_exemplo;"
        # resultado = postgres_hook.get_records(sql)
        # print(f"Resultado da consulta SQL: {resultado}")
        print("PostgresHook inicializado com sucesso (simulação)")
        context["ti"].xcom_push(key="sql_executado", value=True)
        return True
    except Exception as e:
        print(f"Erro ao executar consulta SQL: {e}")
        context["ti"].xcom_push(key="sql_executado", value=False)
        return False


# Função de ramificação para BranchPythonOperator
def branch_func(**context):
    ti = context["ti"]
    sql_executado = ti.xcom_pull(task_ids="task_consulta_sql", key="sql_executado")

    if sql_executado:
        return "task_processar_dados"
    else:
        return "task_erro"


# Task Python: Processar dados (branch sucesso)
def processar_dados(**context):
    print("Processando dados após consulta SQL bem-sucedida")
    return "Dados processados com sucesso"


# Task Python: Tratamento de erro (branch falha)
def tratar_erro(**context):
    print("Tratando erro na consulta SQL")
    return "Erro tratado"


# Definição da DAG
with DAG(
    "dag_pratica_complexa",
    default_args=default_args,
    description="DAG complexa para atividade prática universitária",
    schedule=timedelta(days=1),
    catchup=False,
    tags=["pratica", "universidade", "complexa"],
) as dag:
    # Task 1: Imprimir mensagem
    task_imprimir_mensagem = PythonOperator(
        task_id="task_imprimir_mensagem",
        python_callable=imprimir_mensagem,
    )

    # Task 2: Listar arquivos (BashOperator)
    task_listar_arquivos = BashOperator(
        task_id="task_listar_arquivos",
        bash_command="ls -la",
    )

    # Task 3: Receber mensagem via XCom
    task_receber_mensagem = PythonOperator(
        task_id="task_receber_mensagem",
        python_callable=receber_mensagem,
    )

    # Task 4: Consulta SQL usando PostgresHook
    task_consulta_sql = PythonOperator(
        task_id="task_consulta_sql",
        python_callable=consulta_sql,
    )

    # Task 5: BranchPythonOperator para ramificação
    task_branch = BranchPythonOperator(
        task_id="task_branch",
        python_callable=branch_func,
    )

    # Task 6: Processar dados (branch sucesso)
    task_processar_dados = PythonOperator(
        task_id="task_processar_dados",
        python_callable=processar_dados,
    )

    # Task 7: Tratamento de erro (branch falha)
    task_erro = PythonOperator(
        task_id="task_erro",
        python_callable=tratar_erro,
    )

    # Task 8: Task final (BashOperator)
    task_final = BashOperator(
        task_id="task_final",
        bash_command='echo "DAG executada com sucesso!"',
        trigger_rule="none_failed_or_skipped",
    )

    # Definição do fluxo de execução
    task_imprimir_mensagem >> task_listar_arquivos >> task_receber_mensagem
    task_receber_mensagem >> task_consulta_sql >> task_branch
    task_branch >> [task_processar_dados, task_erro]
    task_processar_dados >> task_final
    task_erro >> task_final
