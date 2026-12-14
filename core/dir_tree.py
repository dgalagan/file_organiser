from dataclasses import dataclass, field
import os

@dataclass
class DirTree:
    roots: list[str] = field(default_factory=list)
    filenames_lookup: dict[str, list[str]] = field(default_factory=dict, repr=False)

    def __post_init__(self):
        for root in self.roots:
            for dirpath, _, filenames in os.walk(root):
                self.filenames_lookup[dirpath] = filenames

    @property
    def all_dirs(self) -> list[str]:
        return list(self.filenames_lookup.keys())

    @property
    def all_files(self) -> list[str]:
        return [os.path.join(dirpath, filename) for dirpath, filenames in self.filenames_lookup.items() for filename in filenames]

    @property
    def dirs_count(self) -> int:
        return len(self.filenames_lookup.keys())
    
    @property
    def files_count(self) -> int:
        return len([file for filepaths in self.filenames_lookup.values() for file in filepaths])

    def files_in_dir(self, path: str) -> list[str]:
        return self.filenames_lookup.get(path, [])

    def subtree_dirs(self, path: str) -> list[str]:
        return [dirpath for dirpath in self.filenames_lookup.keys() if path in dirpath] 

    def subtree_files(self, path: str) -> list[str]:
        return [os.path.join(dirpath, filename) for dirpath in self.subtree_dirs(path) for filename in self.files_in_dir(dirpath)]


