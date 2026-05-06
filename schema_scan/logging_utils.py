import logging
import re


SECRET_PATTERNS = [
    re.compile(r"(password\s*=\s*)([^,\s]+)", re.IGNORECASE),
    re.compile(r"(pass\s*=\s*)([^,\s]+)", re.IGNORECASE),
    re.compile(r"(token\s*=\s*)([^,\s]+)", re.IGNORECASE),
]


class RedactingFormatter(logging.Formatter):
    def format(self, record):
        message = super(RedactingFormatter, self).format(record)
        result = message
        for pattern in SECRET_PATTERNS:
            result = pattern.sub(r"\1***", result)
        return result


def setup_logging(verbose: bool = False):
    level = logging.DEBUG if verbose else logging.INFO
    handler = logging.StreamHandler()
    handler.setFormatter(RedactingFormatter("%(asctime)s %(levelname)s %(message)s"))
    root = logging.getLogger()
    root.setLevel(level)
    root.handlers = [handler]

