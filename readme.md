# goit-de-hw-07 — Apache Airflow

DAG `viper_medal_counts` ([dags/medal_counts_dag.py](dags/medal_counts_dag.py)) рахує медалі в таблиці `olympic_dataset.athlete_event_results` і записує результат у `viper.medal_counts`.

## Завдання DAG

1. `create_table` — створює таблицю `viper.medal_counts` (`IF NOT EXISTS`): `id` (AUTO_INCREMENT, PK), `medal_type`, `count`, `created_at`.
2. `pick_medal` — випадково обирає `Bronze`, `Silver` або `Gold`.
3. `pick_medal_task` — розгалуження (`BranchPythonOperator`): запускає одне з трьох завдань залежно від обраної медалі.
4. `calc_Bronze` / `calc_Silver` / `calc_Gold` — рахують кількість записів з відповідною медаллю й записують у таблицю тип медалі, кількість і час створення.
5. `generate_delay` — `time.sleep(n)`, запускається, якщо одне з попередніх завдань виконано успішно (`trigger_rule=ONE_SUCCESS`).
6. `check_for_correctness` — `SqlSensor` перевіряє, що найновіший запис у таблиці не старший за 30 секунд.

DAG запускається кожні 2 хвилини (`*/2 * * * *`).

## Запуск

```bash
docker compose up -d
```

- Airflow UI: http://localhost:8080 (`airflow` / `airflow`).
- MySQL піднімається в тому ж `docker-compose.yaml`; при першому старті дані з `db/athlete_event_results.csv` завантажуються в `olympic_dataset.athlete_event_results`.

## Результати

Запуски DAG: 9 успішних і 2 невдалих. Невдалі запуски — перевірка сенсора: затримку було збільшено до 35 с, тому запис виявився старшим за 30 с і `check_for_correctness` завершився з помилкою.

![DAG runs](dag_result.png)

Вміст таблиці `viper.medal_counts` і контрольний підрахунок медалей у вихідній таблиці — значення `count` збігаються:

![Query result](query_result.png)
