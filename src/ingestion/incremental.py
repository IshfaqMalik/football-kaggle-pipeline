import logging
from pathlib import Path
import pandas as pd
from src.utils.helpers import load_config

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)


class IncrementalLoad:
    def __init__(self, config_path="config/pipeline_config.yml"):
        self.config = load_config(config_path)
        self.bronze_path = Path(self.config["paths"]["bronze_data_path"])
        self.day2_path = Path(self.config["paths"]["incremental_data_path"])
        self.primary_keys = self.config["incremental_load"]["primary_keys"]

    def detect_changes(self, new_df, existing_df, primary_key):
        if isinstance(primary_key, str):
            primary_key = [primary_key]

        if existing_df.empty:
            return {"inserts": new_df, "updates": pd.DataFrame(), "deletes": pd.DataFrame(),
                    "counts": {"inserts": len(new_df), "updates": 0, "deletes": 0}}

        new_keys = set(map(tuple, new_df[primary_key].values))
        existing_keys = set(map(tuple, existing_df[primary_key].values))

        
        insert_keys = new_keys - existing_keys
        inserts = new_df[new_df[primary_key].apply(tuple, axis=1).isin(insert_keys)]

        
        delete_keys = existing_keys - new_keys
        deletes = existing_df[existing_df[primary_key].apply(tuple, axis=1).isin(delete_keys)]

        
        common_keys = new_keys & existing_keys
        compare_cols = [c for c in new_df.columns if c not in primary_key and not c.startswith("_")]

        common_new = new_df[new_df[primary_key].apply(tuple, axis=1).isin(common_keys)]
        common_old = existing_df[existing_df[primary_key].apply(tuple, axis=1).isin(common_keys)]

        merged = common_new.merge(common_old[primary_key + compare_cols], on=primary_key, suffixes=("_new", "_old"))

        changed_mask = pd.Series(False, index=merged.index)
        for col in compare_cols:
            new_col = f"{col}_new" if f"{col}_new" in merged.columns else col
            old_col = f"{col}_old"
            if old_col in merged.columns:
                changed_mask |= merged[new_col].fillna("").astype(str) != merged[old_col].fillna("").astype(str)

        changed_pks = set(map(tuple, merged.loc[changed_mask, primary_key].values))
        updates = new_df[new_df[primary_key].apply(tuple, axis=1).isin(changed_pks)]

        counts = {"inserts": len(inserts), "updates": len(updates), "deletes": len(deletes)}
        logger.info(f"  {counts['inserts']} inserts, {counts['updates']} updates, {counts['deletes']} deletes")

        return {"inserts": inserts, "updates": updates, "deletes": deletes, "counts": counts}

    def apply_changes(self, existing_df, changes, primary_key):
        if isinstance(primary_key, str):
            primary_key = [primary_key]

        result = existing_df.copy()

        
        if not changes["updates"].empty:
            update_keys = set(map(tuple, changes["updates"][primary_key].values))
            result = result[~result[primary_key].apply(tuple, axis=1).isin(update_keys)]

        # Append inserts and updates
        result = pd.concat([result, changes["inserts"], changes["updates"]], ignore_index=True)

        result = result.drop_duplicates(subset=primary_key, keep="last")
        return result

    def run(self):
        logger.info("Starting Incremental Load")

        for table, pk in self.primary_keys.items():
            day2_file = self.day2_path / f"{table}.csv"
            bronze_file = self.bronze_path / f"{table}_bronze.parquet"

            if not day2_file.exists():
                continue

            logger.info(f"Processing {table}")
            new_df = pd.read_csv(day2_file, low_memory=False)
            existing_df = pd.read_parquet(bronze_file) if bronze_file.exists() else pd.DataFrame()

            changes = self.detect_changes(new_df, existing_df, pk)
            result = self.apply_changes(existing_df, changes, pk)

            result.to_parquet(bronze_file, index=False, engine="pyarrow")
            logger.info(f"  {table}: {len(result)} total rows after merge")

        logger.info("Incremental Load Complete")


if __name__ == "__main__":
    inc = IncrementalLoad()
    inc.run()