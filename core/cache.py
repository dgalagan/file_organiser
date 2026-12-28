from dataclasses import dataclass
import json
import os
import pandas as pd
from settings.col_names import ColNames
from typing import Self
from utils.checks import ensure_not_empty

@dataclass
class Cache:
    path: str
    schema: dict[ColNames, str] = None
    data: pd.DataFrame = None

    def _empty(self) -> None:
        self.data = pd.DataFrame(columns=list(self.schema.keys())).astype(self.schema) if self.schema else pd.DataFrame()

    def _apply_schema(self) -> None:
        if self.schema:
            self.data = self.data.astype(self.schema)

    def _require_loaded(self) -> None:
        if self.data is None:
            raise ValueError("Cache not loaded")

    def _require_data(self) -> None:
        self._require_loaded()
        ensure_not_empty(self.data)

    def load(self) -> Self:
        try:
            self.data = pd.read_json(self.path, orient="index")
            self._apply_schema()
        except FileNotFoundError:
            self._empty()
        return self

    def add(self, new_entries: pd.DataFrame) -> Self:
        self._require_loaded()
        overlap = new_entries.index.intersection(self.data.index)
        if not overlap.empty:
            raise ValueError(f"New entries overlap with existing")
        self.data = pd.concat([self.data, new_entries])
        self._apply_schema()
        return self

    def update(self, changed_entries: pd.DataFrame) -> Self:
        self._require_data()
        self.data.loc[changed_entries.index, changed_entries.columns] = changed_entries
        self._apply_schema()
        return self

    def clone(self, src_to_dest: dict[str, str]) -> Self:
        self._require_data()
        cloned = self.data.loc[list(src_to_dest)].rename(index=src_to_dest)
        self.add(cloned)
        return self

    def delete(self, entry_ids: list) -> Self:
        self._require_data()
        self.data = self.data.drop(index=entry_ids, errors="ignore")
        return self

    def clear(self) -> Self:
         self._empty
         return self

    def save(self) -> None:
        self._require_loaded()
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        records = {file_id: {k: v for k, v in record.items() if pd.notnull(v)} for file_id, record in self.data.to_dict(orient="index").items()}
        with open(self.path, "w") as f:
            json.dump(records, f, indent=4, ensure_ascii=False)