# No Airflow 3, a classe DAG vem de airflow.sdk
# e operadores básicos como BashOperator e PythonOperator ficam no pacote airflow.providers.standard

# No Apache Airflow, o BashOperator funciona como um terminal automatizado dentro da sua DAG: 
# ele executa comandos de shell ou scripts .sh como uma tarefa do fluxo. 
# Se retornar código 0, deu certo; 99, pula; qualquer outro, falha. 

import pendulum ##pendulum é um padrão de uso para o start date, diferente do datetime nativo, ele suporta timezone e é mais robusto para agendamento de DAGs.
from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

def processar_dados(**context): # O context permite acessar metadado em execução
    data_logica = context["logical_date"]
    print(f"executando processamento para a data logica: {data_logica}")


with DAG(
    dag_id="my_daily_dag",
    description="DAG criada manualmente para estudo de agendamento diário",
    start_date=pendulum.datetime(2026, 12, 15, tz="America/Sao_Paulo"),
    schedule='@daily', # Esse agendamento é um atalho padrão pra rodar as tasks sempre a meia noite do dia do start date.
    catchup = False, # catchup false já é padrão do airflow 3, mas é bom deixar explícito. Ele evita que o airflow tente rodar todas as execuções passadas desde o start date.
    tags = ["estudo", "manual"]
) as dag:            

    inicio = BashOperator(
        task_id="inicio_pipeline",
        bash_command="echo 'Iniciando a DAG diária no airflow 3!'",
    )

    tarefa_python = PythonOperator(
        task_id="processar_dados_python",
        python_callable=processar_dados,
    )

    fim = BashOperator(
        task_id="fim_pipeline",
        bash_command="echo 'Pipeline finalizado com sucesso!'",
    )

    # Ordem de execução das tarefas
    inicio >> tarefa_python >> fim 