import logging
from operator import index
from pathlib import Path

import pandas as pd
from pyarrow.compute import index

from src.utils.helpers import load_config


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

class GoldLayerAggregator:
    def __init__(self, config_path = "config/pipeline_config.yml"):
        self.config = load_config(config_path)
        self.bronze_path = Path(self.config["paths"]["bronze_data_path"])
        self.silver_path = Path(self.config["paths"]["silver_data_path"])
        self.gold_path = Path(self.config["paths"]["gold_data_path"])
        self.gold_path.mkdir(parents=True, exist_ok=True)

    def aggregate_player_performance(self):
        df = pd.read_parquet(self.silver_path / "fact_appearances.parquet")
        df = df.groupby(["player_id", "season_derived"]).agg(
        total_goals=("goals", "sum"),
            total_assists=("assists", "sum"),
            total_minutes=("minutes_played", "sum"),
            total_yellow_cards=("yellow_cards", "sum"),
            total_red_cards=("red_cards", "sum"),
            appearances=("appearance_id", "count")
        ).reset_index()
        df.to_parquet(self.gold_path / "player_performance.parquet", index=False)   
        logger.info("Player performance aggregation completed and saved to gold layer.")
    def aggregate_club_performance(self):
        df = pd.read_parquet(self.silver_path / "fact_games.parquet")
        home = df[["home_club_id", "season_derived", 'home_club_goals',"away_club_goals", "outcome"]].copy()
        home = home.rename(columns={
            "home_club_id": "club_id",
            'home_club_goals': 'goals_scored',
            "away_club_goals": "goals_conceded"})
        home["wins"] = (home["outcome"] == "Home Win").astype(int)
        home["losses"] = (home["outcome"] == "Away Win").astype(int)
        home["draws"] = (home["outcome"] == "Draw").astype(int)
        home['matches'] = 1
        away = df[["away_club_id", "season_derived", 'home_club_goals',"away_club_goals", "outcome"]].copy()
        away = away.rename(columns={
            "away_club_id": "club_id",
            'home_club_goals': 'goals_conceded',
            "away_club_goals": "goals_scored"})
        away["wins"] = (away["outcome"] == "Away Win").astype(int)
        away["losses"] = (away["outcome"] == "Home Win").astype(int)
        away["draws"] = (away["outcome"] == "Draw").astype(int)
        away['matches'] = 1        
        df = pd.concat([home, away], ignore_index=True)
        club_performance = df.groupby(["club_id", "season_derived"]).agg(
            total_goals_scored=("goals_scored", "sum"),
            total_goals_conceded=("goals_conceded", "sum"),
            total_wins=("wins", "sum"),
            total_losses=("losses", "sum"),
            total_draws=("draws", "sum"),
            total_matches=("matches", "sum")
        ).reset_index()
        club_performance.to_parquet(self.gold_path / "club_performance.parquet", index=False)   
        logger.info("Club performance aggregation completed and saved to gold layer.")
    def player_valuation_trend(self):
        df = pd.read_parquet(self.bronze_path / "player_valuations_bronze.parquet")
        df['date'] = pd.to_datetime(df['date'], errors='coerce')
        df = df.dropna(subset=['player_id', 'date']).sort_values(['player_id', 'date'])
        df['rolling_average_valuation'] = df.groupby('player_id')['market_value_in_eur'].transform(lambda x: x.rolling(window=3, min_periods=1).mean())
        df = df[['player_id', 'date', 'market_value_in_eur', 'rolling_average_valuation']]
        df.to_parquet(self.gold_path / "player_valuation_trend.parquet", index=False)
        logger.info("Player valuation trend aggregation completed and saved to gold layer.")
    def run(self):
        self.aggregate_player_performance()
        self.aggregate_club_performance()
        self.player_valuation_trend()
        logger.info("All gold layer aggregations completed successfully.")

if __name__ == "__main__":
    aggregator = GoldLayerAggregator()
    aggregator.run()

    