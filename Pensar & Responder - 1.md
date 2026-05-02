**Atividade Prática 2** **\- Criando DAGs**

**Título da Prática:** Construindo e Executando uma DAG Complexa no Apache Airflow

**Objetivos:** Esta atividade prática tem como objetivo aplicar o conhecimento adquirido sobre a criação e operação de Directed Acyclic Graphs (DAGs) no Apache Airflow. Os alunos terão a oportunidade de implementar uma DAG que incorpora diferentes operadores, hooks e o uso de XCom, além de gerenciar um fluxo de execução complexo.

**Materiais, Métodos e Ferramentas:**

●     Computador com acesso à internet.

●     Apache Airflow instalado localmente.

●     Editor de texto ou IDE para programação em Python.

**Atividade Prática**

1\.   Abra o Airflow no seu ambiente local.

2\.   Crie um novo arquivo Python na pasta Dags do Airflow.

3\.   Importe as bibliotecas necessárias do Airflow, como DAG, PythonOperator, BashOperator e PostgresHook.

4\.   Defina uma DAG com várias tasks, incluindo:

●     Uma task Python que realiza uma operação simples, como imprimir uma mensagem.

●     Uma task Bash que executa um comando, como listar arquivos.

●     Uma task que usa o PostgresHook para realizar uma consulta SQL em um banco de dados PostgreSQL.

5\.   Implemente o uso de XCom para transferir dados entre duas tasks.

6\.   Configure um fluxo de execução que inclua ramificações, utilizando o BranchPythonOperator.

7\.   Salve o arquivo e ative a DAG na interface web do Airflow.

8\.   Observe a execução das tasks e o fluxo de execução na interface do Airflow.

