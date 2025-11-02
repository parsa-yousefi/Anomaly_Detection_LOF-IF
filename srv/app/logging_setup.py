from loguru import logger
import os, sys
from pathlib import Path
import json

def setup_logger(app_name: str = "router",
                 level: str = "INFO",
                 logs_dir: str = "./logs",
                 json_mode: bool = False):


    logger.remove()  # remove default
    level = (level or "INFO").upper()

    if json_mode:
        logger.add(sys.stdout,
                   level=level,
                   serialize=True,
                   backtrace=True, diagnose=False)
    else:
        fmt = "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | " \
              "<level>{level: <8}</level> | " \
              "<level>{message}</level>"
        logger.add(sys.stdout,
                   level=level,
                   format=fmt,
                   backtrace=True, diagnose=False)

    # فایل
    Path(logs_dir).mkdir(parents=True, exist_ok=True)
    logfile = os.path.join(logs_dir, f"{app_name}.log")
    logger.add(
        logfile,
        level=level,
        rotation="20 MB", 
        retention="7 days",
        compression="zip",
        enqueue=True,
        serialize=json_mode,
        backtrace=True, diagnose=False
    )

    logger.bind(app=app_name)
    logger.info(f"logger initialized level={level} json={json_mode} file={logfile}")

    return logger
