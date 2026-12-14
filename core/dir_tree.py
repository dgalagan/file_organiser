from dataclasses import dataclass, field
import os

@dataclass
class DirTree:
    root: str
    filenames_lookup: dict[str, list[str]] = field(default_factory=dict, repr=False)
    children_lookup: dict[str, list[str]] = field(default_factory=dict, repr=False)
    
    def __post_init__(self) -> None:
        for dirpath, dirnames, filenames in os.walk(self.root):
            self.filenames_lookup[dirpath] = filenames
            self.children_lookup[dirpath] = dirnames

    @property
    def all_dirs(self) -> list[str]:
        return list(self.filenames_lookup.keys())

    @property
    def all_files(self) -> list[str]:
        return [os.path.join(dirpath, filename) for dirpath, filenames in self.filenames_lookup.items() for filename in filenames]

    @property
    def dirs_count(self) -> int:
        return len(self.children_lookup.values())
    
    @property
    def files_count(self) -> int:
        return len([file for filepaths in self.filenames_lookup.values() for file in filepaths])

    def files_in_dir(self, path: str) -> list[str]:
        return self.filenames_lookup.get(path, [])

    def subtree_dirs(self, path: str) -> list[str]:
        pending = [path]
        dirpaths = []
        while pending:
            dirpath = pending.pop(0)
            dirpaths.append(dirpath)
            pending.extend(os.path.join(dirpath, dirname) for dirname in self.children_lookup.get(dirpath, []) if dirname)
        return dirpaths

    def subtree_files(self, path: str) -> list[str]:
        return [os.path.join(dirpath, filename) for dirpath in self.subtree_dirs(path) for filename in self.files_in_dir(dirpath)]


