from abc import ABC, abstractmethod
from dataclasses import dataclass, field
import pandas as pd
from dataframe.col_filter import ColumnFilter, AllCols
from dataframe.processor import Processor
from dataframe.predicate import Predicate

@dataclass
class Step(ABC):
    @abstractmethod
    def run(self, df: pd.DataFrame) -> pd.DataFrame:
        raise NotImplementedError

# Filter
@dataclass
class FilterCols(Step):
    col_filter: ColumnFilter

    def run(self, df: pd.DataFrame) -> pd.DataFrame:
        cols = self.col_filter.select(df.columns)
        return df[cols]

# Filter
@dataclass
class FilterRows(Step):
    predicate: Predicate

    def run(self, df: pd.DataFrame) -> pd.DataFrame:
        mask = self.predicate.apply(df)
        return df[mask]

# Expand
@dataclass
class ExpandDict(Step):
    col: str
    key_to_col: dict[str, str]
    where: Predicate = None

    def run(self, df: pd.DataFrame):
        # init Series[bool] for row filtering
        mask = self.where.apply(df) if self.where else pd.Series(True, index=df.index)
        # execute calculation
        result = pd.json_normalize(df.loc[mask, self.col])
        # rename result columns
        result = result.rename(columns=self.key_to_col)
        # assign results
        # df[result.columns] = None
        # df.loc[mask, result.columns] = result
        # assign results via concat
        df = pd.concat([df, result], axis=1)
        df = df.drop(columns=self.col)
        return df

# Label
@dataclass
class Label(Step):
    dest_col: str
    label_to_cond: dict[str, Predicate]

    def run(self, df: pd.DataFrame):
        if self.dest_col:
            if self.dest_col not in df.columns:
                df[self.dest_col] = None
            for label, cond in self.label_to_cond.items():
                mask = cond.apply(df) if cond else pd.Series(True, index=df.index)
                df.loc[mask, self.dest_col] = label
        return df

# GroupBy CumOperation
@dataclass
class CumCount(Step):
    col: str
    dest_col: str

    def run(self, df: pd.DataFrame):
        if self.dest_col:
            if self.dest_col not in df.columns:
                df[self.dest_col] = None
            df[self.dest_col] = df.groupby(by=self.col, dropna=False).cumcount()
        return df

# Compute
@dataclass
class Compute(Step):
    processor: Processor
    col_filter: ColumnFilter = field(default_factory=AllCols)
    dest_col: str = None
    where: Predicate = None

    def run(self, df: pd.DataFrame):
        cols = self.col_filter.select(df.columns)
        # init Series[bool] for row filtering
        mask = self.where.apply(df) if self.where else pd.Series(True, index=df.index)
        # execute calculation
        result = self.processor.process(df.loc[mask, cols])
        # assign results
        if self.dest_col:
            if isinstance(result, pd.DataFrame):
                result.columns = [self.dest_col]
            elif isinstance(result, pd.Series):
                result = result.rename(self.dest_col)
            df = pd.concat([df, result], axis=1)
        else:
            df[cols] = None
            df.loc[mask, cols] = result
        # # assign results
        # if self.dest_col:
        #     # if self.dest_col not in df.columns:
        #     #     df[self.dest_col] = None
        #     # df.loc[mask, self.dest_col] = result.squeeze() # dtype misalignment issue
        #     df = pd.concat([df, result], axis=1)
        #     # df[self.dest_col] = result.reindex(df.index, fill_value=None)
        # else:
        #     df[cols] = None
        #     df.loc[mask, cols] = result
        #     # df[cols] = result.reindex(df.index, fill_value=None)
        return df

@dataclass
class Pipeline:
    steps: list[Step]

    def run(self, df: pd.DataFrame) -> pd.DataFrame:
        for step in self.steps:
            df = step.run(df)
        return df