from loguru import logger
import os, sys
from pathlib import Path
import json

def setup_logger(app_name: str = "router",
                 level: str = "INFO",
                 logs_dir: str = "../logs",
                 json_mode: bool = False,
                 show_caller = False):


    logger.remove()  # remove default
    level = (level or "INFO").upper()

    if json_mode:
        logger.add(sys.stdout,
                   level=level,
                   serialize=True,
                   backtrace=True, diagnose=False)
    else:
        base = "{time:YYYY-MM-DD HH:mm:ss.SSS} | {level: <8} | "
        fmt = base + ("{name}:{function}:{line} - " if show_caller else "") + "{message}"

    logger.add(sys.stdout, level=level, format=fmt, enqueue=True, backtrace=False, diagnose=False)
    logger.add(f"{logs_dir}/{app_name}.log",
               rotation="10 MB", retention="7 days",
               level=level, format=fmt, enqueue=True)