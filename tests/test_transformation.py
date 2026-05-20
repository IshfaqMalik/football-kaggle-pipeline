import pytest
import pandas as pd
from src.silver.transformation import Transformation

class TestTransformation:

    def test_normalise_position(self):
        transform = Transformation()
        df = pd.DataFrame({
            "player_id": [1, 2, 3],
            "position": ["Attack", "Midfield", "Defender"]
        })
        result = transform.normalise_position(df)
        assert result["position"].tolist() == ["Forward", "Midfielder", "Defender"]
    
    def test_extract_season(self):
        transform = Transformation()
        df = pd.DataFrame({
            "match_date": ["2020-01-01", "2021-06-15"]
        })
        result = transform.extract_season(df, "match_date")
        assert result["season_derived"].tolist() == [2020, 2021]
    
    def test_standardise_country(self):
        transform = Transformation()
        df = pd.DataFrame({
            "country_of_citizenship": ["United States", "Korea, South"]
        })
        result = transform.standardise_country(df, "country_of_citizenship")
        assert result["country_of_citizenship"].tolist() == ["USA", "South Korea"]
    
    def test_derive_win_loss_draw(self):
        transform = Transformation()
        df = pd.DataFrame({
            "home_club_goals": [2, 1, 0],
            "away_club_goals": [1, 1, 2]
        })
        result = df.apply(transform.derive_win_loss_draw, axis=1)
        assert result.tolist() == ["Home Win", "Draw", "Away Win"]      
    