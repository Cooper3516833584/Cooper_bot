import logging
from logging.handlers import RotatingFileHandler
import colorlog
from zoneinfo import ZoneInfo
from datetime import datetime


class TZFormatter(colorlog.ColoredFormatter):
    def __init__(self, *args, tz="Asia/Shanghai", **kwargs):
        super().__init__(*args, **kwargs)
        self.tz = ZoneInfo(tz)

    def formatTime(self, record, datefmt=None):
        dt = datetime.fromtimestamp(record.created, self.tz)
        if datefmt:
            return dt.strftime(datefmt)
        return dt.isoformat(timespec="seconds")


class Logger:
    def __init__(self, log_name="root", level="INFO", tz="Asia/Shanghai"):
        self.logger = logging.getLogger(log_name)
        self.logger.setLevel(level)

        # 避免重复添加 handler（否则每次 new Logger 都会重复打印）
        if not self.logger.handlers:
            handler = logging.StreamHandler()
            fmt = "%(log_color)s[%(asctime)s Shanghai][%(name)s][%(levelname)s] %(message)s"
            handler.setFormatter(
                TZFormatter(fmt, datefmt="%Y-%m-%d %H:%M:%S", tz=tz)
            )
            self.logger.addHandler(handler)

        self.logger.propagate = False

    def enable_vision_failure_log(self, path):
        name = "vision-failures"
        if any(handler.name == name for handler in self.logger.handlers):
            return
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            handler = RotatingFileHandler(path, maxBytes=512 * 1024, backupCount=2, encoding="utf-8")
        except OSError as error:
            self.warning(f"识图日志无法写入文件（{type(error).__name__}）")
            return
        handler.name = name
        handler.setLevel(logging.WARNING)
        handler.addFilter(lambda record: record.getMessage().startswith("识图失败"))
        handler.setFormatter(TZFormatter("[%(asctime)s Shanghai][%(levelname)s] %(message)s", no_color=True))
        self.logger.addHandler(handler)

    def info(self, message): self.logger.info(message)
    def debug(self, message): self.logger.debug(message)
    def warning(self, message): self.logger.warning(message)
    def error(self, message): self.logger.error(message)



    def exception(self, message): self.logger.exception(message)
log = Logger("bot", "INFO")
