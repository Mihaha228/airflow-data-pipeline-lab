from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import logging
import pandas as pd

default_args = {
    'owner': 'student',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

dag = DAG(
    dag_id='02_extract_from_postgresql',
    default_args=default_args,
    description='Инкрементальная выгрузка из PostgreSQL в DWH',
    schedule_interval='*/10 * * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['postgresql', 'source2']
)


def extract_incremental_users(**context):
    """Инкрементальная выгрузка пользователей — только новые или изменённые записи"""
    source_hook = PostgresHook(postgres_conn_id='source_postgres')

    last_loaded = context['task_instance'].xcom_pull(
        key='last_loaded_ts', task_ids='extract_users'
    ) or '1970-01-01'

    sql = """
        SELECT id, name, email, status, updated_at
        FROM users
        WHERE updated_at > '{}'
        ORDER BY updated_at
    """.format(last_loaded)

    df = source_hook.get_pandas_df(sql)

    if not df.empty:
        new_max_ts = df['updated_at'].max()
    else:
        new_max_ts = last_loaded

    # Приводим Timestamp к строке, иначе XCom не сможет сериализовать
    records = df.to_dict('records')
    for record in records:
        if hasattr(record.get('updated_at'), 'isoformat'):
            record['updated_at'] = record['updated_at'].isoformat()

    context['task_instance'].xcom_push(key='users_data', value=records)
    context['task_instance'].xcom_push(key='last_loaded_ts', value=str(new_max_ts))

    logging.info('Извлечено %d новых/изменённых пользователей из источника', len(df))
    return len(df)


def load_users_to_dwh(**context):
    """Загрузка пользователей в сырой слой DWH"""
    users_data = context['task_instance'].xcom_pull(key='users_data', task_ids='extract_users')

    if not users_data:
        logging.info('Новых данных для загрузки нет')
        return

    dwh_hook = PostgresHook(postgres_conn_id='dwh_connection')

    for user in users_data:
        sql = """
            INSERT INTO raw.pg_users (id, name, email, status, source_updated_at)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
                name = EXCLUDED.name,
                email = EXCLUDED.email,
                status = EXCLUDED.status,
                source_updated_at = EXCLUDED.source_updated_at
        """
        dwh_hook.run(sql, parameters=(
            user['id'],
            user['name'],
            user['email'],
            user['status'],
            user['updated_at']
        ))

    log_sql = """
        INSERT INTO mart.load_log (dag_name, source_name, rows_loaded, status)
        VALUES (%s, %s, %s, %s)
    """
    dwh_hook.run(log_sql, parameters=(
        '02_extract_from_postgresql', 'PostgreSQL', len(users_data), 'SUCCESS'
    ))

    logging.info('Загружено %d пользователей в DWH', len(users_data))


def extract_orders(**context):
    """Выгрузка заказов из базы-источника"""
    source_hook = PostgresHook(postgres_conn_id='source_postgres')
    df = source_hook.get_pandas_df('SELECT id, user_id, amount, order_date FROM orders')

    records = df.to_dict('records')
    for record in records:
        for key, val in record.items():
            if hasattr(val, 'isoformat'):
                record[key] = val.isoformat()

    context['task_instance'].xcom_push(key='orders_data', value=records)
    logging.info('Извлечено %d заказов из источника', len(df))


def load_orders_to_dwh(**context):
    """Загрузка заказов в сырой слой DWH"""
    orders_data = context['task_instance'].xcom_pull(key='orders_data', task_ids='extract_orders')

    if not orders_data:
        logging.info('Нет данных для загрузки заказов')
        return

    dwh_hook = PostgresHook(postgres_conn_id='dwh_connection')

    for order in orders_data:
        sql = """
            INSERT INTO raw.pg_orders (id, user_id, amount, order_date)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (id) DO NOTHING
        """
        dwh_hook.run(sql, parameters=(
            order['id'],
            order['user_id'],
            order['amount'],
            order['order_date']
        ))

    logging.info('Загружено %d заказов в DWH', len(orders_data))


extract_users_task = PythonOperator(
    task_id='extract_users',
    python_callable=extract_incremental_users,
    dag=dag,
)

load_users_task = PythonOperator(
    task_id='load_users',
    python_callable=load_users_to_dwh,
    dag=dag,
)

extract_orders_task = PythonOperator(
    task_id='extract_orders',
    python_callable=extract_orders,
    dag=dag,
)

load_orders_task = PythonOperator(
    task_id='load_orders',
    python_callable=load_orders_to_dwh,
    dag=dag,
)

extract_users_task >> load_users_task
extract_orders_task >> load_orders_task
