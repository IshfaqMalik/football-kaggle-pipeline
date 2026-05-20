from datetime import datetime, timedelta
import pendulum
from airflow.decorators import dag, task
from airflow.operators.python import PythonOperator

from src.ingestion.bronze_table import BronzeTable
from src.data_quality.data_quality import DataQuality
from src.silver.transformation import Transformation
from src.gold.aggregation import GoldLayerAggregator

default_args = {
    'owner': 'ishfaq',
    'start_date': pendulum.now(),
    'depends_on_past': False,
    'retries': 3,
    'retry_delay':timedelta(minutes=3),
    }
@dag(
    default_args=default_args,
    description="Football Analytics Pipeline",
    schedule_interval="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["football", "etl"],
)
def football_analytics_pipeline():

    @task()
    def bronze_ingestion():
        bronze = BronzeTable()
        bronze.run()

    @task()
    def data_quality_checks():
        dq = DataQuality()
        dq.run()

    @task()
    def silver_transformation():
        silver = Transformation()
        silver.run()

    @task()
    def gold_aggregation():
        gold = GoldLayerAggregator()
        gold.run()

    bronze_ingestion() >> data_quality_checks() >> silver_transformation() >> gold_aggregation()

football_analytics_pipeline()