import pytest
import pandas as pd
from src.ingestion.incremental import IncrementalLoad

class TestIncrementalLoad:

    def test_detect_changes(self):
        incremental = IncrementalLoad()
        existing_df = pd.DataFrame({
            "player_id": [1, 2],
            "name": ["Alice", "Bob"],
            
        })
        new_df = pd.DataFrame({
            "player_id": [1,2, 3],
            "name": ["Alice", "Bob", "Charlie"],
            
        })
        result = incremental.detect_changes(new_df, existing_df, primary_key="player_id")
        assert len(result["inserts"]) == 1
        assert len(result["updates"]) == 0
        assert len(result["deletes"]) == 0

    def test_apply_changes(self):
        incremental = IncrementalLoad()
        existing_df = pd.DataFrame({
            "player_id": [1, 2],
            "name": ["Alice", "Bob"],
            
        })
        changes = {
            "inserts": pd.DataFrame({
                "player_id": [3],
                "name": [ "Charlie"],
                
            }),
            "updates": pd.DataFrame({
                "player_id": [2],
                "name": ["Bob Updated"],}
            ),
            "deletes": pd.DataFrame()
        }
        result = incremental.apply_changes(existing_df, changes, primary_key="player_id")
        assert len(result) == 3
        assert set(result["player_id"]) == {1, 2, 3}    
        assert result[result["player_id"] == 2]["name"].values[0] == "Bob Updated"