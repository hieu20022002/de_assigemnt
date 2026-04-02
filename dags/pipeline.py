from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

from datetime import datetime, timedelta
import logging

default_args = {
    'owner': 'minh_hieu',
    'depends_on_past': False,
    'start_date': datetime(2024, 10, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3, 
    'retry_delay': timedelta(minutes=5), 
}

with DAG(
    'event_ingestion_pipeline',
    default_args=default_args,
    description='Automated ingestion and transformation for event data',
    schedule_interval='@daily',
    catchup=False
) as dag:

    def log_start_task(**kwargs):
        logging.info(f"Bắt đầu pipeline cho ngày: {kwargs['ds']}")
        logging.info("Kiểm tra sự tồn tại của file nguồn...")

    start_logging = PythonOperator(
        task_id='start_logging',
        python_callable=log_start_task,
        provide_context=True,
    )

    create_and_clear_staging = PostgresOperator(
        task_id='create_and_clear_staging',
        postgres_conn_id='postgres_default',
        sql="""
            CREATE TABLE IF NOT EXISTS staging_events (
                event_id UUID,
                event_timestamp TIMESTAMP,
                entity_id INTEGER,
                zone_id INTEGER,
                destination_id INTEGER,
                vendor_id INTEGER,
                event_type TEXT,
                rate_type TEXT,
                duration INTEGER,
                passenger_count NUMERIC,
                value NUMERIC,
                sub_value NUMERIC,
                total_value NUMERIC,
                payment_method TEXT
            );
            TRUNCATE TABLE staging_events;
        """
    )

    load_csv = PostgresOperator(
        task_id='load_csv_to_staging',
        postgres_conn_id='postgres_default',
        sql="""
            COPY staging_events FROM '/docker-entrypoint-initdb.d/de_assessment_data.csv'
            WITH (FORMAT csv, HEADER true);
        """
    )

    transform_dimensions = PostgresOperator(
        task_id='transform_dimensions',
        postgres_conn_id='postgres_default',
        sql="""
            INSERT INTO dim_zones (zone_id) SELECT DISTINCT zone_id FROM staging_events ON CONFLICT DO NOTHING;
            INSERT INTO dim_vendors (vendor_id) SELECT DISTINCT vendor_id FROM staging_events ON CONFLICT DO NOTHING;
            INSERT INTO dim_payment_methods (payment_method) SELECT DISTINCT payment_method FROM staging_events ON CONFLICT DO NOTHING;
            INSERT INTO dim_event_types (event_type) SELECT DISTINCT event_type FROM staging_events ON CONFLICT DO NOTHING;
            INSERT INTO dim_destination (destination_id) SELECT DISTINCT destination_id FROM staging_events ON CONFLICT DO NOTHING;
            INSERT INTO dim_rate (rate_type) SELECT DISTINCT rate_type FROM staging_events ON CONFLICT DO NOTHING;
        """
    )

    transform_fact = PostgresOperator(
        task_id='transform_fact',
        postgres_conn_id='postgres_default',
        sql="""
        INSERT INTO fact_events (
            event_id, event_timestamp, entity_id, zone_id, destination_id, vendor_id, event_type, payment_method, rate_type,
            duration, value, sub_value, total_value, passenger_count
        )
        SELECT 
            event_id, 
            event_timestamp::TIMESTAMP, 
            entity_id, zone_id, destination_id, vendor_id, event_type, payment_method, rate_type,
            duration, value, sub_value, total_value, passenger_count
        FROM staging_events
            ON CONFLICT (event_id) DO NOTHING;
        """
    )

    def log_success_task(**kwargs):
        logging.info(f"Pipeline hoàn thành thành công cho ngày: {kwargs['ds']}")

    end_logging = PythonOperator(
        task_id='end_logging',
        python_callable=log_success_task,
        provide_context=True,
    )

    start_logging >> create_and_clear_staging >> load_csv >> transform_dimensions >> transform_fact >> end_logging