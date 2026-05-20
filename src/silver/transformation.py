import logging
from pathlib import Path

import pandas as pd

from src.utils.helpers import load_config


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

class Transformation:
    def __init__(self, config_path = "config/pipeline_config.yml"):
        self.config = load_config(config_path)
        self.bronze_path = Path(self.config["paths"]["bronze_data_path"])
        self.silver_path = Path(self.config["paths"]["silver_data_path"])
        self.tables = self.config["tables"]
        self.silver_path.mkdir(parents=True, exist_ok=True)
    def normalise_position(self, df):
        position_map = {'Attack':'Forward',
                        'Goalkeeper': 'Goalkeeper',
                        'Defender': 'Defender',
                        'Midfield': 'Midfielder',
                        'Missing': 'Unknown'}
        df['position'] = df['position'].fillna('Missing')
        df['position'] = df['position'].replace(position_map)
        return df 
    def extract_season(self, df, date_col):
        df[date_col] = pd.to_datetime(df[date_col], errors='coerce')
        df['season_derived'] =  df[date_col].dt.year
        return df 
    def standardise_country (self, df, col_name):
        country_map = {"United States": "USA",
                       "Korea, South": "South Korea",
                       "Korea, North": "North Korea",
                       "Cote d'Ivoire": "Ivory Coast",
                       "DR Congo": "Democratic Republic of the Congo",
                       "Bosnia-Herzegovina": "Bosnia and Herzegovina",
                       "Hongkong": "Hong Kong",
                       "Neukaledonien": "New Caledonia",
                       "Southern Sudan": "South Sudan",}
        df[col_name] = df[col_name].replace(country_map)
        return df
    def derive_win_loss_draw(self, row):
        if row['home_club_goals'] > row['away_club_goals']:
            return 'Home Win'
        elif row['home_club_goals'] < row['away_club_goals']:
            return 'Away Win'
        else:
            return 'Draw'
    def build_dimplayer(self):
        players = pd.read_parquet(self.bronze_path / "players_bronze.parquet")
        players = players.drop_duplicates(subset="player_id", keep="last")
        players = self.normalise_position(players)
        players = self.standardise_country(players, "country_of_citizenship")

        dim_players = players[[
            "player_id", "name", "date_of_birth", "country_of_citizenship",
            "current_club_id", "current_club_name", "position",
            "foot", "height_in_cm", "market_value_in_eur", "highest_market_value_in_eur"
        ]]

        today = pd.Timestamp.now().strftime("%Y-%m-%d")
        scd2_path = self.silver_path / "dim_players.parquet"

        if scd2_path.exists():
            existing = pd.read_parquet(scd2_path)
            current = existing[existing["is_current"] == True].copy()
            tracked = ["current_club_id", "current_club_name", "market_value_in_eur", "position"]

            merged = dim_players.merge(
                current[["player_id"] + tracked],
                on="player_id", how="left", suffixes=("_new", "_old")
            )

            changed_mask = pd.Series(False, index=merged.index)
            for col in tracked:
                new_col = f"{col}_new" if f"{col}_new" in merged.columns else col
                old_col = f"{col}_old"
                if old_col in merged.columns:
                    changed_mask |= merged[new_col].astype(str).fillna("") != merged[old_col].astype(str).fillna("")

            changed_ids = merged.loc[changed_mask, "player_id"].unique()
            new_ids = set(dim_players["player_id"]) - set(current["player_id"])

            result = existing.copy()
            close_mask = (result["player_id"].isin(changed_ids)) & (result["is_current"] == True)
            result.loc[close_mask, "end_date"] = today
            result.loc[close_mask, "is_current"] = False

            new_records = dim_players[dim_players["player_id"].isin(set(changed_ids) | new_ids)].copy()
            new_records["effective_date"] = today
            new_records["end_date"] = "9999-12-31"
            new_records["is_current"] = True
            result = pd.concat([result, new_records], ignore_index=True)

            logger.info(f"SCD2 dim_players: {len(changed_ids)} changed, {len(new_ids)} new")
        else:
            result = dim_players.copy()
            result["effective_date"] = today
            result["end_date"] = "9999-12-31"
            result["is_current"] = True
            logger.info(f"SCD2 dim_players: initial load {len(result)} records")

        result.to_parquet(scd2_path, engine="pyarrow", index=False)
        logger.info("Completed building dim_players")
    def build_dimclub(self):
        clubs = pd.read_parquet(self.bronze_path / "clubs_bronze.parquet")
        clubs = clubs.drop_duplicates()
        
        dim_clubs = clubs[['club_id', 'club_code', 'name', 'domestic_competition_id',
                           'total_market_value', 'squad_size', 'average_age', 'foreigners_number',
                            'foreigners_percentage', 'national_team_players', 'stadium_name',
                            'stadium_seats', 'net_transfer_record', 'coach_name', 'last_season']]
        dim_clubs.to_parquet(self.silver_path / "dim_clubs.parquet", engine='pyarrow', index=False)
        logger.info("Completed building dim_clubs table")
    def build_dim_competitions(self):
        competitions = pd.read_parquet(self.bronze_path / "competitions_bronze.parquet")
        competitions = competitions.drop_duplicates()
        competitions = self.standardise_country(competitions, 'country_name')
        dim_competitions = competitions[['competition_id', 'competition_code', 'name', 'sub_type', 'type',
                                         'country_id', 'country_name', 'domestic_league_code', 'confederation','total_clubs',]]
        dim_competitions.to_parquet(self.silver_path / "dim_competitions.parquet", engine='pyarrow', index=False)
        logger.info("Completed building dim_competitions table")
    def build_fact_appearances(self):
        appearances = pd.read_parquet(self.bronze_path / "appearances_bronze.parquet")
        appearances = appearances.drop_duplicates()
        appearances = self.extract_season(appearances,"date")
        fact_appearances = appearances[['appearance_id', 'game_id', 'player_id', 'player_club_id', 'player_current_club_id', 
                                        'competition_id', 'date', 'season_derived',
                                       'yellow_cards', 'red_cards', 'goals', 'assists', 'minutes_played']]
        fact_appearances.to_parquet(self.silver_path / "fact_appearances.parquet", engine='pyarrow', index=False)
        logger.info("Completed building fact_appearances table")
    def build_fact_games(self):
        games = pd.read_parquet(self.bronze_path / "games_bronze.parquet")
        games = games.drop_duplicates()
        games = self.extract_season(games,"date")
        games['outcome'] = games.apply(self.derive_win_loss_draw, axis=1)
        fact_games = games[['game_id', 'competition_id', 'date', 'season_derived',
                            'home_club_id', 'away_club_id',  
                            'home_club_goals', 'away_club_goals', 'outcome', 'aggregate', 'competition_type']]
        fact_games.to_parquet(self.silver_path / "fact_games.parquet", engine='pyarrow', index=False)
        logger.info("Completed building fact_games table")
    def build_dim_date(self):
        games = pd.read_parquet(self.bronze_path / "games_bronze.parquet")
        dates = pd.to_datetime(games["date"], errors="coerce").dropna().unique()
        dim_date = pd.DataFrame({"date": dates})
        dim_date = dim_date.sort_values("date")
        dim_date["year"] = dim_date["date"].dt.year
        dim_date["month"] = dim_date["date"].dt.month
        dim_date["day"] = dim_date["date"].dt.day
        dim_date["day_of_week"] = dim_date["date"].dt.day_name()
        dim_date["quarter"] = dim_date["date"].dt.quarter
        dim_date["is_weekend"] = dim_date["date"].dt.dayofweek >= 5
        dim_date.to_parquet(self.silver_path / "dim_date.parquet", engine="pyarrow", index=False)
        logger.info("Completed building dim_date table")
    

    def run(self):
        logger.info("Starting Silver Transformations")
        self.build_dimplayer()
        self.build_dimclub()
        self.build_dim_competitions()
        self.build_dim_date()
        self.build_fact_appearances()
        self.build_fact_games()
        logger.info("Silver Transformations Complete")
if __name__ == "__main__":
    transformer = Transformation()
    transformer.run()