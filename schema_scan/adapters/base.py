from abc import ABCMeta, abstractmethod

from schema_scan.config import ProfileConfig
from schema_scan.core.models import SchemaSnapshot


class BaseAdapter(object, metaclass=ABCMeta):
    def __init__(self, profile: ProfileConfig):
        self.profile = profile
        self.last_scan_stats = {}

    @abstractmethod
    def list_tables(self):
        raise NotImplementedError

    @abstractmethod
    def scan(self) -> SchemaSnapshot:
        raise NotImplementedError
