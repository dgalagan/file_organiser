from dataclasses import dataclass
import os
from typing import ClassVar
from core.cache import Cache
from settings.col_names import ColNames

REGISTER_SCHEMA: dict[ColNames, str] = {
    ColNames.ROOT:          "str",
    ColNames.FILE_PATH:     "str",
    ColNames.MODIFIED_AT:   "float64",
    ColNames.SIZE:          "int64",
    ColNames.EXIF_ARGS:     "str"
}

@dataclass
class Storage:
    EXIF_NAME: ClassVar[str] = "exif_cache.json"
    REGISTER_NAME: ClassVar[str] = "register_cache.json"
    
    exif: Cache | None = None
    register: Cache | None = None

    @classmethod
    def load(cls, storage_dir: str) -> "Storage":
        return cls(
            exif=Cache(path=os.path.join(storage_dir, cls.EXIF_NAME)).load(),
            register=Cache(path=os.path.join(storage_dir, cls.REGISTER_NAME), schema=REGISTER_SCHEMA).load()
        )