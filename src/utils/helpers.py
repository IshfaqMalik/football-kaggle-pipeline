import yaml

def load_config(config_path="config/pipeline_config.yml"):
    """Load pipeline configuration from YAML file."""
    with open(config_path, "r") as f:
        return yaml.safe_load(f)
