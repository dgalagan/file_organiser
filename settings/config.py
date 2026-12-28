from core.exif import Exif
from dataclasses import dataclass
from settings.col_names import ColNames as c
import json
import os
import pandas as pd
from typing import ClassVar

EXIFTOOL_PATH = "D:/Development/Software/Projects/file_organiser/bin/exif/exiftool(-k).exe"
EXIFTOOL_ENCODING = "utf-8"
EXIFTOOL_BATCH_SIZE = 50

def load_category_by_ext(path: str) -> dict[str, str]:
    try:
        df = pd.read_csv(path, usecols=[c.FILE_EXT, c.FILE_CATEGORY])
    except OSError:
        print(f"Warning: failed to load category mapping from {path}")
        return {}
    return dict(zip(df[c.FILE_EXT], df[c.FILE_CATEGORY]))

def load_dir_structure(path: str) -> dict[str, list[str]]:
    try:
        with open(path, 'r') as f:
            dir_structure: dict[str, dict[str, bool]] = json.load(f)
    except OSError:
        print(f"Warning: failed to load directory structure from {path}")
        return {}
    return {category: [layer for layer, enabled in layers.items() if enabled] for category, layers in dir_structure.items()}

@dataclass
class Config:
    EXT_INFO_FILE: ClassVar[str] = "ext_info.csv"
    DIR_STRUCTURE_FILE: ClassVar[str] = "dir_structure.json"
    
    exiftool: Exif
    category_by_ext: dict[str, str]
    dir_structure: dict[str, list[str]]

    @classmethod
    def load(cls, config_dir: str) -> "Config":
        return cls(
            exiftool=Exif(path=EXIFTOOL_PATH, encoding=EXIFTOOL_ENCODING, batch_size=EXIFTOOL_BATCH_SIZE),
            category_by_ext=load_category_by_ext(os.path.join(config_dir, cls.EXT_INFO_FILE)),
            dir_structure=load_dir_structure(os.path.join(config_dir, cls.DIR_STRUCTURE_FILE))
        )