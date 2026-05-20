import pandas as pd 
import os
import sys


from src.ingestion.bronze_table import BronzeTable

ingestion = BronzeTable(config_path="config/pipeline_config.yml")
ingestion.run()
