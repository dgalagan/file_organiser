from core.col_names import ColNames
from core.parser import DateParser
from dataframe.pipeline import Pipeline, Compute, Label, ExpandDict
from dataframe.col_filter import NameFilter
from dataframe.processor import ElementProcessor, RowProcessor, ColProcessor
from dataframe.predicate import Predicate, Condition, AllRows
import datetime as dt
import pandas as pd
from utils.path import load_os_stat
import os
from typing import Literal

StatMetrics = Literal["st_size", "st_mtime", "st_dev", "st_ino"]

###############################
########### HELPERS ###########
###############################

def duplicated(df: pd.DataFrame, keep: Literal[False, "first", "last"]) -> pd.DataFrame:
    return df.duplicated(keep=keep)

def join_path_parts(row: pd.Series) -> str:
    return os.sep.join([str(value) for value in row.values if pd.notna(value)])

def get_earliest_year(row: pd.Series) -> int:
    timestamp = row.min()
    if pd.isna(timestamp):
        timestamp = 0.0
    return dt.datetime.fromtimestamp(timestamp).year

def get_worksheets_count(heading_pairs: list, target_headings: list[str] = []) -> int:
    if not isinstance(heading_pairs, list):
        return None
    for i, heading in enumerate(heading_pairs):
        if heading in target_headings and i + 1 < len(heading_pairs):
            return heading_pairs[i + 1]
        return 0

# def calc_partial_hash(path: str, hash_algo: str, parts: int, read_cap: int) -> dict:
#     hash_func = getattr(hashlib, hash_algo)
#     file_size = os.path.getsize(path)
#     file_parts = file_size // parts
#     # remainder = file_size % parts
#     byte_steps = [file_parts * step for step in range(parts)]
#     combined_hash = hash_func()
#     try:
#         with open(path, "rb") as f:
#             for byte_step in byte_steps:
#                 f.seek(byte_step, 0)
#                 data = f.read(read_cap)
#                 combined_hash.update(data)
#         return {"hash": combined_hash.hexdigest()}
#     except PermissionError:
#         return {"hash": ""}

###############################
#### DF PIPELINE FUNCTIONS ####
###############################

def add_os_stat(src_col: str, stat_to_dest_cols: dict[StatMetrics, str]):
    '''
    Write OS stat metric(s) of path(s) from src_col to the column(s) defined
    in stat_to_dest_col.
    '''
    # Type check
    if not isinstance(src_col, str):
        raise TypeError(f"Source column must be str, got {type(src_col)}")
    if not isinstance(stat_to_dest_cols, dict):
        raise TypeError(f"Metric to destination column must be dict, got {type(stat_to_dest_cols)}")
    
    return Pipeline(
        [
            Compute(
                ElementProcessor(load_os_stat, metrics=stat_to_dest_cols.keys()),
                NameFilter(src_col),
                dest_col=ColNames.OS_STAT
            ),
            ExpandDict(
                col=ColNames.OS_STAT,
                key_to_col=stat_to_dest_cols,
            )
        ]
    )

def add_labels(dest_col: str, label_map: dict[str, Predicate]):
    return Label(
        dest_col=dest_col,
        label_to_cond=label_map
    )

def add_earliest_year(src_cols: list[str], dest_col: str, date_parser: DateParser, cond: AllRows | Condition = AllRows()):
    return Pipeline(
        [
            Compute(
                ElementProcessor(date_parser.parse),
                NameFilter(src_cols),
                where=cond 
            ),
            Compute(
                RowProcessor(get_earliest_year),
                NameFilter(src_cols),
                dest_col=dest_col,
                where=cond 
            )
        ]
    )


# def get_country(row: pd.Series, geocoder: RGeocoder) -> str | None:
#     lat, lon = row[ColNames.EXIF_GPS_LATITUDE], row[ColNames.EXIF_GPS_LONGITUDE]
#     if pd.isna(lat) or pd.isna(lon):
#         return None
#     return geocoder.query([(lat, lon)])[0]["cc"]


# def add_image_country(src_cols: list[str], dest_col: str, geocoder: RGeocoder, cond: AllRows | Condition = AllRows()):
#     return Compute(
#         RowProcessor(get_country, geocoder=geocoder),
#         NameFilter(src_cols),
#         dest_col=dest_col,
#         where=cond
#     )

def add_n_worksheets(src_cols: list[str], dest_col: str, cond: AllRows | Condition = AllRows()):
    return Compute(
        ElementProcessor(get_worksheets_count, target_headings=["Worksheets", "Листы"]),
        NameFilter(src_cols), 
        dest_col=dest_col,
        where=cond
    )

def build_path(src_cols: list[str], dest_col: str, cond: AllRows | Condition = AllRows()):
    return Compute(
        RowProcessor(join_path_parts),
        col_filter=NameFilter(src_cols),
        dest_col=dest_col,
        where=cond
    )