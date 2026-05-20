import pytest
import pandas as pd
from pathlib import Path
import tempfile
import os
from src.data_quality.data_quality import DataQuality

class TestDataQuality:

    def test_check_nulls(self):
        dq = DataQuality()
        df = pd.DataFrame({
            "player_id": [1, 2, None],
            "name": ["Alice", None, "Charlie"]
        })
        report = dq.check_nulls(df, ["player_id", "name"], "players")
        assert report["player_id"] == 1
        assert report["name"] == 1

    def test_check_duplicates(self):
        dq = DataQuality()
        df = pd.DataFrame({
            "player_id": [1, 2, 2],
            "name": ["Alice", "Bob", "Bob"]
        })
        duplicate_count = dq.check_duplicates(df, "players")
        assert duplicate_count == 1

    def test_check_referential_integrity(self):
        dq = DataQuality()
        parent_df = pd.DataFrame({
            "team_id": [10, 20],
            "team_name": ["Team A", "Team B"]
        })
        child_df = pd.DataFrame({
            "player_id": [1, 2],
            "team_id": [10, 30]  
        })
        missing_refs = dq.check_referential_integrity(child_df, parent_df, "team_id", "team_id", "players")
        assert missing_refs == 1 
    
    def test_check_ranges_pass(self):
        dq = DataQuality()
        df = pd.DataFrame({
            "minutes_played": [0, 90, 120],
            "goals": [0, 5, 3]
        })
        result = dq.check_ranges(df, "appearances", {"minutes_played": {"min": 0}, "goals": {"min": 0}})
        assert result["minutes_played"] == 0
        assert result["goals"] == 0

    def test_check_ranges_fail(self):
        dq = DataQuality()
        df = pd.DataFrame({
            "goals": [0, 5, -1],
            "minutes_played": [90, -5, 60]
        })
        result = dq.check_ranges(df, "appearances", {"goals": {"min": 0}, "minutes_played": {"min": 0}})
        assert result["goals"] == 1
        assert result["minutes_played"] == 1