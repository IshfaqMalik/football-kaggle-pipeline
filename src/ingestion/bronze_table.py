import logging
import pandas as pd
from pathlib import Path


from src.utils.helpers import load_config   


logging.basicConfig(level=logging.INFO, 
                    format="%(asctime)s - %(levelname)s - %(message)s"
                    )
logger = logging.getLogger(__name__)

class BronzeTable:
    def __init__(self, config_path="config/pipeline_config.yml"):
        self.config = load_config(config_path)
        
        self.source_path = Path(
            self.config["paths"]["raw_data_path"])
        self.bronze_path = Path(
            self.config["paths"]["bronze_data_path"])
        self.tables = self.config["tables"]
        self.bronze_path.mkdir(parents=True, exist_ok=True)
       

    def ingest_data(self, table_name: str):
        csv_path= self.source_path / f"{table_name}.csv"
        if not csv_path.exists():
            logger.warning(f"Source file {table_name} does not exist.")
            return 
        
        logger.info(f"Reading CSV file from {csv_path}")
        df = pd.read_csv(csv_path)
        #Schema enforcement
        schema = self.config["schemas"].get(table_name)
        for col, dtype in schema.items():
            if col in df.columns:
                try:
                    if dtype == "datetime":
                        df[col] = pd.to_datetime(df[col], errors='coerce')
                    elif dtype == "int64":
                        df[col] = pd.to_numeric(df[col], errors='coerce').astype('Int64')
                    elif dtype == "float64":
                        df[col] = pd.to_numeric(df[col], errors='coerce')
                    elif dtype == "str":
                            df[col] = df[col].astype(str)    
                except Exception as e:
                    logger.error(f"Error occurred while processing column {col} in {table_name}: {e}")
        df['source_file'] = csv_path.name
        df['_ingestion_timestamp'] = pd.Timestamp.now("UTC")

        output_path = self.bronze_path / f"{table_name}_bronze.parquet"
        logger.info(f"writing parquet file to {output_path}")

        df.to_parquet(output_path,
                      engine = 'pyarrow',
                        index=False)
        logger.info(f"Ingestion Complete for {table_name}")

    def run(self):
        
        for table_name in self.tables:
            self.ingest_data(table_name)
        logger.info("All tables ingested successfully.")

if __name__ == "__main__":
    bronze_table = BronzeTable(config_path="config/pipeline_config.yml")
    bronze_table.run()
