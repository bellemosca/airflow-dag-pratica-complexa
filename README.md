# DAG Complexa - Atividade Prática 2

Projeto de automação utilizando Apache Airflow 3 para atividades acadêmicas.

## Instalação e Execução

Este projeto utiliza o gerenciador de pacotes `uv`.

### 1. Instalação de dependências
```bash
uv sync
```

### 2. Configuração de ambiente
```bash
export AIRFLOW_HOME=$(pwd)
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
```

### 3. Inicializar banco de dados
```bash
uv run airflow db migrate
```

### 4. Criar usuário e senha
```bash
uv run python configurar_usuario.py
```

- **URL**: http://localhost:8080
- **Usuário**: (O que você definiu no script)
- **Senha**: (A que você definiu no script)

### 5. Iniciar o Airflow
```bash
uv run airflow standalone
```

## Componentes da DAG

- **PythonOperator**: Execução de scripts Python e manipulação de XCom.
- **BashOperator**: Execução de comandos shell.
- **BranchPythonOperator**: Implementação de lógica condicional de fluxo.
- **PostgresHook**: Interface para integração com PostgreSQL (necessário configurar Connection ID `postgres_default`).

## Notas Técnicas (Airflow 3.x)

Para garantir a compatibilidade com a versão 3.x do Airflow, as seguintes alterações foram aplicadas ao código original:
- Substituição de `schedule_interval` por `schedule` na definição da DAG.
- Substituição da função depreciada `days_ago` pelo uso da biblioteca `pendulum`.
- Utilização do *Simple Auth Manager* para autenticação no modo standalone.

## Observação sobre o PostgresHook

A task `task_consulta_sql` utiliza o `PostgresHook` de forma simulada. O código está implementado e comentado no arquivo `dags/dag_pratica_complexa.py`. Para executar a consulta SQL real, é necessário:

1. Ter um banco de dados PostgreSQL acessível.
2. Configurar a conexão no Airflow com o Connection ID `postgres_default` (menu Admin > Connections).
3. Descomentar as linhas correspondentes no arquivo da DAG.
