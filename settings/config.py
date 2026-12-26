from dataclasses import dataclass

@dataclass
class Config:
    register: Cache
    metadata: Cache
    exif: Exif
    ref: pd.DataFrame
    csv_writer: CSVWriter
    dir_structure: dict[str, list[tuple[str, bool]]]


config = Config(
    register=Cache(path=REGISTER_PATH, writer=json_writer, loader=json_loader, schema=REGISTRY_SCHEMA),
    metadata=Cache(path=METADATA_PATH, writer=json_writer, loader=json_loader, schema=None),
    exif=Exif(path=EXIFTOOL_PATH, encoding=EXIFTOOL_ENCODING, batch_size=EXIFTOOL_BATCH_SIZE),
    ref=ref_data,
    csv_writer=CSVWriter(encoding="utf-8-sig"),
    dir_structure=load_json(DIR_STRUCTURE_PATH),
)