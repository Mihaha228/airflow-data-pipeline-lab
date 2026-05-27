from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import logging

# ============================================================
# Персональное задание: Sendik Mikhail
# DAG для построения витрины данных (mart-слой)
# Объединяет заказы из API и пользователей из PostgreSQL
# ============================================================

default_args = {
    'owner': 'sendik-mikhail',
    'retries': 2,
    'retry_delay': timedelta(minutes=2),
    'email_on_failure': False,
    'sla': timedelta(minutes=30),
}

dag = DAG(
    dag_id='04_build_mart_orders_users',
    default_args=default_args,
    description='Витрина данных: заказы + пользователи (mart-слой)',
    schedule_interval='0 */4 * * *',  # каждые 4 часа
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['mart', 'personal', 'sendik-mikhail']
)


def check_raw_data(**context):
    """Проверяем наличие данных в raw-слое перед построением витрины"""
    dwh_hook = PostgresHook(postgres_conn_id='dwh_connection')

    result_orders = dwh_hook.get_first("SELECT COUNT(*) FROM raw.api_orders WHERE status != 'test'")
    result_users = dwh_hook.get_first("SELECT COUNT(*) FROM raw.pg_users")

    orders_count = result_orders[0] if result_orders else 0
    users_count = result_users[0] if result_users else 0

    logging.info(f"📊 В raw-слое: {orders_count} заказов из API, {users_count} пользователей из PostgreSQL")

    context['task_instance'].xcom_push(key='orders_count', value=orders_count)
    context['task_instance'].xcom_push(key='users_count', value=users_count)

    if orders_count == 0 and users_count == 0:
        logging.warning("⚠️ Данные в raw-слое отсутствуют. Витрина будет пустой.")

    return orders_count


def build_orders_users_mart(**context):
    """
    Строим витрину: соединяем API-заказы с пользователями из PostgreSQL.
    Используется подход ELT — данные уже загружены в raw, здесь трансформируем.
    """
    dwh_hook = PostgresHook(postgres_conn_id='dwh_connection')

    # Очищаем витрину перед перестройкой (full refresh)
    dwh_hook.run("TRUNCATE TABLE mart.orders_with_users")
    logging.info("🗑️ Витрина mart.orders_with_users очищена")

    # Строим витрину: join api_orders с pg_users
    sql = """
        INSERT INTO mart.orders_with_users (order_id, user_name, email, amount, order_date)
        SELECT
            ao.order_id,
            COALESCE(pu.name, 'Неизвестный')   AS user_name,
            COALESCE(pu.email, 'no-email')       AS email,
            ao.amount,
            ao.order_date::date                  AS order_date
        FROM raw.api_orders ao
        LEFT JOIN raw.pg_users pu
            ON ao.customer_id = pu.id
        WHERE ao.status != 'test'
        ORDER BY ao.order_date DESC
    """
    dwh_hook.run(sql)

    result = dwh_hook.get_first("SELECT COUNT(*) FROM mart.orders_with_users")
    rows_loaded = result[0] if result else 0

    logging.info(f"✅ Витрина mart.orders_with_users построена: {rows_loaded} записей")
    context['task_instance'].xcom_push(key='mart_rows', value=rows_loaded)
    return rows_loaded


def log_mart_build(**context):
    """Записываем результат построения витрины в лог загрузок"""
    dwh_hook = PostgresHook(postgres_conn_id='dwh_connection')

    mart_rows = context['task_instance'].xcom_pull(key='mart_rows', task_ids='build_mart')

    log_sql = """
        INSERT INTO mart.load_log (dag_name, source_name, rows_loaded, status)
        VALUES (%s, %s, %s, %s)
    """
    dwh_hook.run(log_sql, parameters=(
        '04_build_mart_orders_users',
        'mart (api_orders + pg_users)',
        mart_rows or 0,
        'SUCCESS'
    ))

    logging.info(f"📝 Лог записан: {mart_rows} строк в витрине")


# ---- Задачи ----

check_task = PythonOperator(
    task_id='check_raw_data',
    python_callable=check_raw_data,
    dag=dag,
)

build_task = PythonOperator(
    task_id='build_mart',
    python_callable=build_orders_users_mart,
    dag=dag,
)

log_task = PythonOperator(
    task_id='log_result',
    python_callable=log_mart_build,
    dag=dag,
)

# ---- Порядок выполнения ----
check_task >> build_task >> log_task
