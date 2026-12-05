import random
import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.utils.trigger_rule import TriggerRule as tr

# Назва з'єднання з базою даних MySQL (Admin -> Connections)
connection_name = "goit_mysql_db"

# Схема й таблиця для результатів
schema = "viper"
table = f"{schema}.medal_counts"

# Затримка перед сенсором, сек. Якщо поставити > 30 (наприклад, 35), сенсор впаде.
delay_seconds = 15

medals = ["Bronze", "Silver", "Gold"]


# 2. Випадково обирає тип медалі
def pick_medal():
    medal = random.choice(medals)
    print(f"Picked medal: {medal}")
    return medal


# 3. Розгалуження: обирає завдання залежно від обраної медалі
def pick_medal_task(ti):
    medal = ti.xcom_pull(task_ids="pick_medal")
    return f"calc_{medal}"


# 5. Затримка виконання
def generate_delay():
    print(f"Sleeping for {delay_seconds} seconds")
    time.sleep(delay_seconds)


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 11, 14, 0, 0),
}

with DAG(
        "viper_medal_counts",
        default_args=default_args,
        schedule_interval='*/2 * * * *',
        catchup=False,
        tags=["viper"],
) as dag:

    # 1. Створює таблицю (і схему, якщо її ще немає)
    create_table = MySqlOperator(
        task_id="create_table",
        mysql_conn_id=connection_name,
        sql=[
            f"CREATE DATABASE IF NOT EXISTS {schema};",
            f"""
            CREATE TABLE IF NOT EXISTS {table} (
                id INT AUTO_INCREMENT PRIMARY KEY,
                medal_type VARCHAR(16),
                count INT,
                created_at DATETIME
            );
            """,
        ],
    )

    # 2. Випадковий вибір медалі
    pick_medal_op = PythonOperator(
        task_id="pick_medal",
        python_callable=pick_medal,
    )

    # 3. Розгалуження
    pick_medal_task_op = BranchPythonOperator(
        task_id="pick_medal_task",
        python_callable=pick_medal_task,
    )

    # 4. Три завдання: підрахунок медалей певного типу та запис у таблицю
    calc_tasks = [
        MySqlOperator(
            task_id=f"calc_{medal}",
            mysql_conn_id=connection_name,
            sql=f"""
            INSERT INTO {table} (medal_type, count, created_at)
            SELECT '{medal}', COUNT(*), NOW()
            FROM olympic_dataset.athlete_event_results
            WHERE medal = '{medal}';
            """,
        )
        for medal in medals
    ]

    # 5. Затримка, якщо одне з попередніх завдань виконано успішно
    generate_delay_op = PythonOperator(
        task_id="generate_delay",
        python_callable=generate_delay,
        trigger_rule=tr.ONE_SUCCESS,
    )

    # 6. Сенсор: найновіший запис не старший за 30 секунд
    check_for_correctness = SqlSensor(
        task_id="check_for_correctness",
        conn_id=connection_name,
        sql=f"""
        SELECT TIMESTAMPDIFF(SECOND, MAX(created_at), NOW()) <= 30
        FROM {table};
        """,
        mode="poke",
        poke_interval=5,
        timeout=6,
    )

    create_table >> pick_medal_op >> pick_medal_task_op >> calc_tasks
    calc_tasks >> generate_delay_op >> check_for_correctness
