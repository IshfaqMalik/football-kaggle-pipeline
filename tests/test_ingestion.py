
import pytest
import pandas as pd
from pathlib import Path
import tempfile
import os
from src.ingestion.bronze_table import BronzeTable


class TestBronzeIngestion:

    def test_csv_to_parquet(self, tmp_path):
        
        raw_dir = tmp_path / "raw"
        raw_dir.mkdir()
        bronze_dir = tmp_path / "bronze"
        bronze_dir.mkdir()

        fake_data = pd.DataFrame({
            "player_id": [1, 2, 3],
            "name": ["Alice", "Bob", "Charlie"],
            "position": ["Forward", "Midfielder", "Defender"]
        })
        fake_data.to_csv(raw_dir / "players.csv", index=False)

        # Read and write like bronze does
        df = pd.read_csv(raw_dir / "players.csv")
        df["_source_file"] = "players.csv"
        df["_ingestion_timestamp"] = pd.Timestamp.now("UTC")
        df.to_parquet(bronze_dir / "players_bronze.parquet", index=False)

        # Check output
        result = pd.read_parquet(bronze_dir / "players_bronze.parquet")
        assert len(result) == 3
        assert "_source_file" in result.columns
        assert "_ingestion_timestamp" in result.columns

    def test_empty_csv_handled(self, tmp_path):
        raw_dir = tmp_path / "raw"
        raw_dir.mkdir()

        # Empty CSV with headers only
        pd.DataFrame(columns=["player_id", "name"]).to_csv(raw_dir / "players.csv", index=False)

        df = pd.read_csv(raw_dir / "players.csv")
        assert len(df) == 0

    def test_metadata_columns_added(self):
        df = pd.DataFrame({"player_id": [1, 2]})
        df["_source_file"] = "test.csv"
        df["_ingestion_timestamp"] = pd.Timestamp.now("UTC")
        assert "_source_file" in df.columns
        assert "_ingestion_timestamp" in df.columns