from core.cache import Cache
from core.exif import Exif
from dataclasses import dataclass
from settings.constants import OUTPUT_DIR_PATH, REGISTER_PATH, METADATA_PATH, EXT_TO_CATEGORY_PATH, DIR_STRUCTURE_PATH
import pandas as pd

EXIFTOOL_PATH = "D:/Development/Software/Projects/file_organiser/bin/exif/exiftool(-k).exe"
EXIFTOOL_ARGS = ["-j", "-G", "-all", "--File:Directory"]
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
    dir_structure: dict[str, list[tuple[str, bool]]]
    ref: pd.DataFrame
    
config = Config(
    register=Cache(path=REGISTER_PATH, writer=json_writer, loader=json_loader, schema=REGISTRY_SCHEMA),
    metadata=Cache(path=METADATA_PATH, writer=json_writer, loader=json_loader, schema=None),
    exif=Exif(path=EXIFTOOL_PATH, encoding=EXIFTOOL_ENCODING, batch_size=EXIFTOOL_BATCH_SIZE),
    ref=ref_data,
    dir_structure=load_json(DIR_STRUCTURE_PATH),
)