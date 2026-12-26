from core.cache import Cache
from core.exif import Exif
from dataclasses import dataclass
from dataframe.write import JSONWriter
from dataframe.load import JSONLoader
from settings.col_names import ColNames as c
from settings.constants import REGISTER_PATH, METADATA_PATH, EXT_TO_CATEGORY_PATH, DIR_STRUCTURE_PATH
import pandas as pd
import json

EXIFTOOL_PATH = "D:/Development/Software/Projects/file_organiser/bin/exif/exiftool(-k).exe"
EXIFTOOL_ENCODING = "utf-8"
EXIFTOOL_BATCH_SIZE = 50

REGISTRY_SCHEMA = {
    c.ROOT: "str",
    c.FILE_PATH: "str",
    c.MODIFIED_AT: "float64",
    c.SIZE: "int64",
    c.EXIF_ARGS: "str"
}

@dataclass
class Config:
    register: Cache
    metadata: Cache
    exif: Exif
    category_by_ext: dict[str, str]
    dir_structure: dict[str, list[str]]

def load_category_by_ext(path: str = EXT_TO_CATEGORY_PATH) -> dict[str, str]:
    try:
        df = pd.read_csv(path, usecols=[c.FILE_EXT, c.FILE_CATEGORY])
    except OSError:
        print(f"Warning: failed to load category mapping from {path}")
        return {}
    return dict(zip(df[c.FILE_EXT], df[c.FILE_CATEGORY]))

def load_dir_structure(path: str = DIR_STRUCTURE_PATH) -> dict[str, list[str]]:
    try:
        with open(path, 'r') as f:
            dir_structure: dict[str, dict[str, bool]] = json.load(f)
    except OSError:
        print(f"Warning: failed to load directory structure from {path}")
        return {}
    return {category: [layer for layer, enabled in layers.items() if enabled] for category, layers in dir_structure.items()}

def load_config() -> Config:
    return Config(
        register=Cache(path=REGISTER_PATH, writer=JSONWriter(orient="index", force_ascii=False), loader=JSONLoader(orient="index"), schema=REGISTRY_SCHEMA),
        metadata=Cache(path=METADATA_PATH, writer=JSONWriter(orient="index", force_ascii=False), loader=JSONLoader(orient="index"), schema=None),
        exif=Exif(path=EXIFTOOL_PATH, encoding=EXIFTOOL_ENCODING, batch_size=EXIFTOOL_BATCH_SIZE),
        category_by_ext=load_category_by_ext(),
        dir_structure=load_dir_structure()
    )