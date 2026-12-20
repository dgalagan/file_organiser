from core.col_names import ColNames
from core.parser import DateParser
from dataframe.pipeline import Pipeline, Compute, Label
from dataframe.col_filter import NameFilter
from dataframe.processor import ElementProcessor, RowProcessor
from dataframe.predicate import Predicate, Condition, AllRows
import datetime as dt
import pandas as pd
import os
from typing import Literal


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

###############################
#### DF PIPELINE FUNCTIONS ####
###############################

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

def build_path(src_cols: list[str], dest_col: str, cond: AllRows | Condition = AllRows()):
    return Compute(
        RowProcessor(join_path_parts),
        col_filter=NameFilter(src_cols),
        dest_col=dest_col,
        where=cond
    )