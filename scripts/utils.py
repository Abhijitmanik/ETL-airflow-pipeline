from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"


def project_path(*parts: str) -> Path:
    return PROJECT_ROOT.joinpath(*parts)


def load_config(config_path: str | Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    load_dotenv(project_path(".env"))
    path = Path(config_path)
    with path.open("r", encoding="utf-8") as config_file:
        return yaml.safe_load(config_file)


def ensure_runtime_paths(config: dict[str, Any]) -> None:
    paths = config["paths"]
    project_path(paths["raw_dir"]).mkdir(parents=True, exist_ok=True)
    project_path(paths["processed_dir"]).mkdir(parents=True, exist_ok=True)
    project_path(paths["log_file"]).parent.mkdir(parents=True, exist_ok=True)
    project_path(paths["state_file"]).parent.mkdir(parents=True, exist_ok=True)


def setup_logger(name: str, log_file: Path) -> logging.Logger:
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if logger.handlers:
        return logger

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s"
    )

    stream_handler = logging.StreamHandler()
    stream_handler.setFormatter(formatter)
    logger.addHandler(stream_handler)

    file_handler = logging.FileHandler(log_file)
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    return logger


def read_pipeline_state(state_file: Path) -> dict[str, Any]:
    if not state_file.exists():
        return {"last_run_at": None}

    with state_file.open("r", encoding="utf-8") as state_handle:
        return json.load(state_handle)


def write_pipeline_state(state_file: Path, state: dict[str, Any]) -> None:
    with state_file.open("w", encoding="utf-8") as state_handle:
        json.dump(state, state_handle, indent=2)


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
