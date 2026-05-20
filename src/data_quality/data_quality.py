import json
import logging
from pathlib import Path

import pandas as pd

from src.utils.helpers import load_config


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)


class DataQuality:
    def __init__(self, config_path = "config/pipeline_config.yml"):
        self.config = load_config(config_path)
        self.bronze_path = Path(self.config["paths"]["bronze_data_path"])
        self.tables = self.config["tables"]
        self.dq_report_path = Path(self.config["paths"]["dq_report_path"])
        self.dq_report_path.mkdir(parents=True, exist_ok=True)

    def check_nulls(self, df: pd.DataFrame, columns: list, table_name: str):
        missing_report = {}

        for col in columns:
            if col not in df.columns:
                logger.warning(f"{table_name}.{col} column missing")
                missing_report[col] = "column_missing"
                continue

            missing_count = int(df[col].isnull().sum())
            missing_report[col] = missing_count

            if missing_count > 0:
                logger.warning(
                    f"{table_name}.{col} contains {missing_count} missing values"
                )

        return missing_report

    def check_duplicates(self, df: pd.DataFrame, table_name: str):
        duplicate_count = int(df.duplicated().sum())

        if duplicate_count > 0:
            logger.warning(
                f"{table_name} contains {duplicate_count} duplicate rows"
            )

        return duplicate_count

    def check_referential_integrity(
        self,
        child_df: pd.DataFrame,
        parent_df: pd.DataFrame,
        child_col: str,
        parent_col: str,
        table_name: str
    ):
        child_keys = set(child_df[child_col].dropna().unique())
        parent_keys = set(parent_df[parent_col].dropna().unique())

        orphans = child_keys - parent_keys
        orphan_count = len(orphans)

        if orphan_count > 0:
            logger.warning(
                f"{table_name}.{child_col}: {orphan_count} orphan keys found. "
                f"Sample: {list(orphans)[:5]}"
            )

        return orphan_count

    def check_ranges(self, df: pd.DataFrame, table_name: str, range_rules: dict):
        violations = {}

        for col, bounds in range_rules.items():
            if col not in df.columns:
                logger.warning(f"{table_name}.{col} column missing")
                violations[col] = "column_missing"
                continue

            count = 0

            if "min" in bounds:
                count += int((df[col].dropna() < bounds["min"]).sum())

            if "max" in bounds:
                count += int((df[col].dropna() > bounds["max"]).sum())

            if count > 0:
                logger.warning(f"{table_name}.{col}: {count} out of range")

            violations[col] = count

        return violations

    def run(self):
        logger.info("Starting Data Quality Checks")

        report = {}

        for table in self.tables:
            parquet_path = self.bronze_path / f"{table}_bronze.parquet"

            if not parquet_path.exists():
                logger.warning(
                    f"Bronze file for {table} does not exist. Skipping DQ checks."
                )
                continue

            logger.info(f"Reading bronze parquet file for {table} from {parquet_path}")

            df = pd.read_parquet(parquet_path, engine="pyarrow")
            table_report = {}

            null_cols = (
                self.config["data_quality"]
                .get("null_checks", {})
                .get(table, [])
            )

            if null_cols:
                table_report["nulls"] = self.check_nulls(df, null_cols, table)

            table_report["duplicates"] = self.check_duplicates(df, table)

            range_rules = (
                self.config["data_quality"]
                .get("range_rules", {})
                .get(table, {})
            )

            if range_rules:
                table_report["ranges"] = self.check_ranges(df, table, range_rules)

            report[table] = table_report
        #referential integrity
        ref_rules = self.config["data_quality"].get("referential_integrity", {})

        for rule in ref_rules:
            child_table = rule["child_table"]
            parent_table = rule["parent_table"]
            child_col = rule["child_column"]
            parent_col = rule["parent_column"]

            child_path = self.bronze_path / f"{child_table}_bronze.parquet"
            if not child_path.exists():
                logger.warning(f"Child table {child_table}not found")
                continue

            parent_path = self.bronze_path / f"{parent_table}_bronze.parquet"
            if not parent_path.exists():
                logger.warning(f"Parent table {parent_table} not found")
                continue
            child_df = pd.read_parquet(child_path, engine="pyarrow")
            parent_df = pd.read_parquet(parent_path, engine="pyarrow")
            orphan_count = self.check_referential_integrity(child_df, parent_df, child_col, parent_col, child_table)

            if child_table not in report:
                report[child_table] = {}
            if "referential_integrity" not in report[child_table]:
                report[child_table]["referential_integrity"] = {}
            report[child_table]["referential_integrity"][f"{child_col}_orphans"] = orphan_count

        

        report_file = self.dq_report_path / "dq_report.json"
        with open(report_file, "w") as f:
            json.dump(report, f, indent=2, default=str)

        logger.info(f"DQ report saved to {report_file}")
        logger.info("Data Quality Checks Completed")

        return report


if __name__ == "__main__":
    dq = DataQuality(config_path="config/pipeline_config.yml")
    dq.run()

            

       