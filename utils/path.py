import ctypes
import hashlib
import os
import shutil
from typing import Iterable, Iterator
from utils.strings import strip_text, lstrip_text, rstrip_text, split_text, count_letters, uppercase_text

# General
def is_path(path: str) -> bool:
    return os.path.exists(path)

def is_parent(path: str, of_path: str) -> bool:
    # if not is_path(path):
    #     raise ValueError(f"Provided path '{path}' does not exists")
    # elif not is_path(of_path):
    #     raise ValueError(f"Provided path '{of_path}' does not exist")
    common_path = get_common_path([path, of_path]) 
    return path == common_path and path != of_path

def get_drive(path: str) -> str:
    if not os.path.isabs(path):
        raise ValueError(f"expected a abs path, got: {path!r}")
    drive, tail = os.path.splitdrive(path)
    return drive + os.sep

def get_common_path(paths: Iterable[str]) -> str:
    return os.path.commonpath(paths)

def get_normalized_path(path: str, path_separator: str = os.sep) -> str:
    normalized_path = strip_text(path, char_to_remove=path_separator)
    letters_count = count_letters(normalized_path)
    chars_count = len(normalized_path)
    if letters_count == 1 and chars_count == 2:
        return normalized_path + path_separator
    elif letters_count == 1 and chars_count == 1:
        return normalized_path + ":" + path_separator
    return normalized_path

def get_parents(path: str, start: str | None = None) -> Iterator[str]:
    # the input could be abs path as well as relative
    
    # abs path: D:\\HDD Data\\1_uniques -> final loop iter -> head = "D:\\", tail = ""
    # rel path: HDD Data\\1_uniques (rel to D:\\) -> final loop iter -> head = "", tail = "HDD Data"

    # if trailing \\ left D:\\HDD Data\\1_uniques\\: head = "D:\\HDD Data\\1_uniques", tail = ""
    # os.path.normpath return "." which is current directory for input ""

    path = os.path.normpath(path) # remove trailing slashes
    is_abs = os.path.isabs(path)

    if start:
        start = os.path.normpath(start) # remove trailing slashes
        if not is_parent(start, path):
            return
        
    current = path
    while current:
        head, tail = os.path.split(current)
        
        # head reaches start
        if head == start:
            # yield head
            break

        if is_abs:
            if not tail:
                break
        else:
            if not head:
                break
        current = head
        yield head

def path_depth(path: str, path_separator: str = os.sep):
    # remove heading\trailing path separators like "\\folder", "folder\\"
    normalized_path = strip_text(path, char_to_remove=path_separator)
    # split path into list of parts
    path_parts = split_text(normalized_path, path_separator)
    return len(path_parts) # implement empty normalized path case

def depth_from_path(path: str, from_path: str):
    rel_path = os.path.relpath(path, from_path)
    if rel_path == os.curdir:
        return 0
    return path_depth(rel_path)

def depth_from_drive(path: str): # drive is 0 level
    path = rstrip_text(path, char_to_remove=os.sep)
    drive, rest = os.path.splitdrive(path)
    rel_path = os.path.relpath(path, drive)
    if rel_path == os.curdir:
        return 0
    return path_depth(rest)

# File specific
def is_file(path: str) -> bool:
    return os.path.isfile(path)

def is_readonly(path: str) -> bool:
    FILE_ATTRIBUTE_READONLY = 0x1
    attrs = ctypes.windll.kernel32.GetFileAttributesW(path)
    if attrs == -1:
        return False
    return bool(attrs & FILE_ATTRIBUTE_READONLY)

def is_hidden(path: str) -> bool:
    FILE_ATTRIBUTE_HIDDEN = 0x2
    attrs = ctypes.windll.kernel32.GetFileAttributesW(path)
    if attrs == -1:
        return False
    return bool(attrs & FILE_ATTRIBUTE_HIDDEN)

def is_system(path: str) -> bool:
    FILE_ATTRIBUTE_SYSTEM = 0x4
    attrs = ctypes.windll.kernel32.GetFileAttributesW(path)
    if attrs == -1:
        return False
    return bool(attrs & FILE_ATTRIBUTE_SYSTEM)

def is_accessible(path: str) -> bool:
    try:
        with open(path, "rb", buffering=0) as f:
            f.read(0)
        return True
    except (PermissionError, OSError, IOError):
        return False

def get_file_dir(path: str) -> str:
    if not is_file(path):
        raise FileNotFoundError(f"No such file: {path}")
    return os.path.dirname(path)

def get_filename(path) -> str:
    return os.path.basename(path)

def get_stem(filename: str) -> str:
    return os.path.splitext(filename)[0]

def get_ext(filename: str) -> str:
    return os.path.splitext(filename)[1]

def parse_filename(filename: str, separator: str = "."):
    filename = strip_text(filename, char_to_remove=separator) # remove leading and trailing dots
    stem, ext = os.path.splitext(filename)
    ext = lstrip_text(ext, separator)
    return stem, ext

def move(src_path: str, dest_path: str) -> bool:
    try:
        if os.path.exists(dest_path):
            # raise RuntimeError("File already exists at destination")
            # implement logging
            return False
        os.makedirs(os.path.dirname(dest_path), exist_ok=True)
        shutil.move(src_path, dest_path)
        if os.path.exists(src_path):
            # raise RuntimeError("Source file still exists")
            # implement logging
            return False
        return True
    except Exception as e:
        # implement logging
        return False

def copy(src_path: str, dest_path: str) -> bool:
    try:
        if os.path.exists(dest_path):
            # implement logging
            # raise RuntimeError("File already exists at destination")
            return False
        os.makedirs(os.path.dirname(dest_path), exist_ok=True)
        shutil.copy2(src_path, dest_path)
        return True
    except Exception as e:
        # implement logging
        return False

def load_os_stat(path: str, metrics: list[str]) -> dict:
    try:
        stat = os.stat(path)
        return {metric: getattr(stat, metric) for metric in metrics}
    except (OSError, FileNotFoundError):
        # implement logging
        return {metric: None for metric in metrics}

def calc_file_hash(path: str, hash_algo: str = "md5", buf_size: int = 65536) -> str:
    try:
        # hashlib.algorithms_available
        hash_func = hashlib.new(hash_algo)
        with open(path, "rb") as f:
            while True:
                data = f.read(buf_size)
                if not data:
                    break
                hash_func.update(data)
        return hash_func.hexdigest()
    except PermissionError:
        return ""

# Dirs specific
def is_dir(path:str) -> bool:
    return os.path.isdir(path)

def is_empty(path:str) -> bool:
    if not is_dir(path):
        raise NotADirectoryError(f"Provided path '{path}' is not a dir")
    return not os.listdir(path)

def remove_dir(path: str) -> bool:
    try:
        os.rmdir(path)
        return True
    except OSError as e:
        # implement logging functionality -> Errors.ELEMENTS["exception"].build(indent=3, path=path, errno=e.errno) #--- Error ---
        return False