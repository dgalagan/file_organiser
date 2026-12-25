import argparse
from cli.components import bool_summary, tqdm_bar
from settings.constants import OUTPUT_DIR_PATH, REGISTER_PATH, METADATA_PATH, EXT_TO_CATEGORY_PATH, DIR_STRUCTURE_PATH
from core.cache import Cache
from core.col_names import ColNames as c, add_prefix
from core.col_filter_presets import  metadata_filter, CREATE_DT_KW, ACCESS_DT_KW, MODIFY_DT_KW
from core.dir_tree import DirTree
from core.parser import DateParser, DT_NULLS
from core.exif import Exif
from dataclasses import dataclass
from dataframe.write import CSVWriter, JSONWriter
from dataframe.load import JSONLoader
import numpy as np
import time
import os
import pandas as pd
import reverse_geocoder as rg
from typing import Any, Callable, Literal
from tqdm import tqdm
from utils.checks import ensure_not_empty, ensure_drive_space
from utils.prompts import request_move_approval, request_depth
from utils.path import  get_stem, get_ext, path_depth, depth_from_path, move, copy, remove_dir, get_parents, calc_file_hash
from utils.json import load_json, save_json

###############################
############ TO-DO ############
###############################

# [info] move between drive updates file id
# [info] with shutil.copy2 atime and ctime updated, mtime preserved
# [info] CacheKey blends inodedev, inode
# [info] File Category becomes primary key and will be used as base dir hierarchy dimension under which all other dimensions will be stored
# [info] level-position on the global ruler (levels from drive)
# [info] depth-subtree depth below dir (dir itself = 0)

# [error] df.loc[mask, col] = [(0,0)] * len(subset) does not work "Must have equal len keys and value when setting with an ndarray"

# [scan_directories] instead of os.walk(), create recursion based on os.scandir()
# [scan_directories] try while loop / stack approach
# [df] rename Predicate class into RowMask or RowFilter, remove where from Compute and Transform
# [df] develop partial hash function
# [df] in Combined filter if selected empty return AllCols
# [df] ensure coherence of dtypes between different steps in df processing
# [df] check read csv encoding cp852 for ref table read
# [dir_structure] add extensions layer to Other category 

# add
# [Category 1]
#   |__FileHashDupLabel
#      |__EarliestYear
#         |__Category Specific Dim
# [Category 2]
#   |__FileHashDupLabel
#      |__EarliestYear
#         |__Category Specific Dim

# https://tedboy.github.io/python_stdlib/generated/generated/os.stat_result.html
StatFields = Literal[
    "st_mode", "st_ino", "st_dev", "st_nlink", "st_uid", "st_gid", "st_size", "st_atime", "st_mtime", "st_ctime"
]

EXIFTOOL_PATH = "D:/Development/Software/Projects/file_organiser/bin/exif/exiftool(-k).exe"
EXIFTOOL_ARGS = ["-j", "-G", "-all", "--File:Directory"]
EXIFTOOL_ENCODING = "utf-8"
EXIFTOOL_BATCH_SIZE = 50

FALLBACK_CATEGORY = "Other"

OPERATIONS = {"copy": copy, "move": move}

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
    ref: pd.DataFrame
    csv_writer: CSVWriter
    dir_structure: dict[str, list[tuple[str, bool]]]

###############################
########### HELPERS ###########
###############################

def latest_run_id() -> str:
    move_history = load_json("cache\\move_history.json")
    run_id = max(move_history.keys())
    if not run_id:
        raise ValueError("No runs to restore")
    return run_id


def stat_to_dict(stat: os.stat_result) -> dict[StatFields, Any]:
    return {attr: getattr(stat, attr) for attr in dir(stat) if attr.startswith("st")}

def stat_records(stat: os.stat_result, fields: list[StatFields]) -> dict[StatFields, Any]:
    return {field: getattr(stat, field) for field in fields}


def collect_parents(paths: list[str]) -> dict[str: list[str]]:
    return {path: [parent for parent in get_parents(path) if parent in paths] for path in paths}

def needs_disk_space(src_dev_id: pd.Series, dest_dev_id: pd.Series, op_name: str) -> pd.Series:
    if op_name == "move":
        return src_dev_id != dest_dev_id
    return pd.Series(True, index=src_dev_id.index)

def check_drive_space(files_df: pd.DataFrame) -> None:
    by_dev_id = files_df.groupby(c.DEST_INODE_DEV).agg(dest_root=(c.DEST_ROOT, "first"), required_space=(c.SIZE, "sum"))
    by_dev_id.apply(lambda row: ensure_drive_space(row["dest_root"], row["required_space"]), axis=1)

def column_map(key: pd.Series, value: pd.Series) -> dict[str, str]:
    return dict(zip(key, value))


def dirs_between(root_file_pairs: list[tuple[str, str]]) -> list[str]:
    filedirs = set()
    for root, filepath in root_file_pairs:
        for filedir in get_parents(filepath, root):
            if filedir in filedirs:
                break
            filedirs.add(filedir)
    return sorted(filedirs, key=path_depth, reverse=True)

def remove_dirs_between(root_file_pairs: list[tuple[str, str]]) -> pd.Series:
    dirpaths = dirs_between(root_file_pairs)
    rm_results = {dirpath: remove_dir(dirpath) for dirpath in tqdm(dirpaths, desc="Remove dirs", bar_format=tqdm_bar())}
    return pd.Series(rm_results, dtype=bool)


def execute_op(files_df: pd.DataFrame, register: Cache, metadata: Cache, op_func: Callable, timestamp) -> None:
    # needed columns: 
    # ColNames.ROOT, dest(ColNames.ROOT), dest(ColNames.INODE_DEV)
    # ColNames.FILE_ID, ColNames.FILE_PATH, dest(ColNames.FILE_PATH), ColNames.SIZE
    # file id changes on copy, or on move between drives

    op_name = op_func.__name__
    
    if op_name == "move":
        files_df["requires_space"] = files_df[c.INODE_DEV] != files_df[c.DEST_INODE_DEV]
    else:
        files_df["requires_space"] = True

    check_drive_space(files_df.loc[files_df["requires_space"]])

    # Execute operation
    src_dest_pairs = files_df[[c.FILE_PATH, c.DEST_FILE_PATH]].to_records(index=False).tolist()
    files_df["op_result"] = [op_func(src, dest) for src, dest in tqdm(src_dest_pairs, desc=op_name.capitalize(), bar_format=tqdm_bar())]
    print(bool_summary(files_df["op_result"], label={True: "done", False: "failed"}))
    files_df = files_df.loc[files_df["op_result"]]

    files_df[c.OS_STAT] = files_df[c.DEST_FILE_PATH].apply(os.stat).apply(stat_records, fields=["st_ino"])
    files_df = files_df.join(pd.json_normalize(files_df[c.OS_STAT]))
    files_df = files_df.rename(columns={"st_ino": c.DEST_INODE})
    
    files_df[c.DEST_FILE_ID] = files_df[c.DEST_INODE_DEV].astype(str) + files_df[c.DEST_INODE].astype(str)
    files_df = files_df.set_index(c.DEST_FILE_ID, drop=False)

    # Update cache
    upd_subset = files_df[[c.DEST_ROOT, c.DEST_FILE_PATH]].rename(columns=lambda col: col.removeprefix("Dest"))
    clone_ids_map = dict(zip(files_df.loc[files_df["requires_space"], c.FILE_ID], files_df.loc[files_df["requires_space"], c.DEST_FILE_ID]))
    delete_ids = list(clone_ids_map) if op_name =="move" else []
    for cache, dropna in [(register, False), (metadata, True)]:
        cache.clone(clone_ids_map).delete(delete_ids).update(upd_subset).save(dropna=dropna)

    if op_name == "move":
        
        # Remove emptied directories
        root_file_pairs = files_df[[c.ROOT, c.FILE_PATH]].to_records(index=False).tolist()
        rm_result = remove_dirs_between(root_file_pairs)
        print(bool_summary(rm_result, label={True: "removed", False: "kept"}))

        # Log source root and path
        move_history = load_json("cache\\move_history.json")
        move_history[timestamp] = files_df[[c.ROOT, c.FILE_PATH]].to_dict(orient="index")
        save_json(move_history, "cache\\move_history.json")

def save_summary(files_df: pd.DataFrame, timestamp) -> None:
    files_df = files_df.dropna(axis="columns", how="all")
    report_path = os.path.join(OUTPUT_DIR_PATH, f"{timestamp}{os.sep}organise.csv") # distinguish between restore and organise
    CSVWriter(encoding="utf-8-sig").save(files_df, report_path)
    print(f"Summary saved -> {report_path}")

###############################
####### FUNCTIONALITY #########
###############################

def reorganise(
        dir_path: str,
        config: Config,
     ) -> None:
    return organise(
        src_roots=[dir_path],
        dest_root=dir_path,
        op_name="move",
        config=config,
    )

def restore(
        run_id: str,
        config: Config,
        op_name: str = "move"
    ) -> None:

    print(f"{op_name.upper()} FILES")

    # Record start timestamp in nanoseconds
    timestamp = time.time_ns()
    
    # Load operation
    op_func = OPERATIONS[op_name]

    if op_name == "move":
        request_move_approval()
    
    # Load cache
    register, metadata = config.register, config.metadata
    
    # if not os.path.exists(data_path):
    #     raise FileNotFoundError(f"Report not found: {data_path}")

    move_history = load_json("cache\\move_history.json")
    loaded_history = move_history.get(run_id, {})
    ensure_not_empty(loaded_history, name="files")

    files_df = pd.DataFrame.from_dict(loaded_history, orient="index")
    files_df = files_df.rename(columns={col: add_prefix(col, "Dest") for col in files_df.columns})
    files_df = files_df.join(register.data, how="left")
    src_dev_id = {src_root: os.stat(src_root).st_dev for src_root in files_df[c.ROOT].unique()}
    dest_dev_id = {dest_root: os.stat(dest_root).st_dev for dest_root in files_df[c.DEST_ROOT].unique()}
    files_df[c.INODE_DEV] = files_df[c.ROOT].map(src_dev_id)
    files_df[c.DEST_INODE_DEV] = files_df[c.DEST_ROOT].map(dest_dev_id)
    files_df[c.FILE_ID] = files_df.index
    
    # Run operation pipeline
    execute_op(files_df, register, metadata, op_func, timestamp)
    # Save summary
    save_summary(files_df, timestamp)

def organise(
        src_roots: list[str],
        dest_root: str,
        config: Config,
        op_name: str = "copy",
        file_categories: None | list[str] = None,
        clear_cache: bool = False,
    ) -> None:
    
    # implement category consistency check
    
    print(f"{op_name.upper()} FILES")

    # Record start timestamp in nanoseconds
    timestamp = time.time_ns()
    
    # Load operation
    op_func = OPERATIONS[op_name]

    if op_name == "move":
        request_move_approval()

    # Load cache
    register, metadata = config.register, config.metadata
    
    # Clear cache tables if requested
    if clear_cache:
        metadata.clear()
        register.clear()
    
    # Load external service
    exif = config.exif
    
    # Load dir structure
    dir_structure = config.dir_structure
    ref_df = config.ref.set_index(c.FILE_EXT)

    # Normalize incoming paths
    src_roots = list(set(os.path.normpath(src_root) for src_root in src_roots))
    dest_root = os.path.normpath(dest_root)
    is_reorganise = src_roots == [dest_root]
    
    # Relate the source dirs to each other by their paths alone: going up a path
    # needs no disk access, while finding children would require walking the disk.
    # Each source dir maps to its ancestors among the source dirs, nearest first.
    parents_lookup: dict[str, list[str]] = collect_parents(src_roots)
    tree = DirTree([src_root for src_root, parents in parents_lookup.items() if not parents])
    ordered = {path: parents for path, parents in sorted(parents_lookup.items(), key=lambda parents: parents[0])}

    files_df = pd.DataFrame() 
    for root in ordered:
        subtree_files = tree.subtree_files(root)
        subtree_files_df = pd.DataFrame(subtree_files, columns=[c.FILE_PATH])
        subtree_files_df = subtree_files_df.loc[~subtree_files_df[c.FILE_PATH].isin(files_df.get(c.FILE_PATH, pd.Series()))]
        subtree_files_df[c.ROOT] = root
        subtree_files_df[c.FILE_DIR_DEPTH] = subtree_files_df[c.FILE_PATH].apply(lambda filepath: depth_from_path(filepath, root))
        subtree_files_df[c.FILE_NAME] = subtree_files_df[c.FILE_PATH].apply(os.path.basename)
        subtree_files_df[c.FILE_STEM] = subtree_files_df[c.FILE_NAME].apply(get_stem)
        subtree_files_df[c.FILE_EXT] = subtree_files_df[c.FILE_NAME].apply(get_ext)
        subtree_files_df[c.FILE_EXT_UPPER] = subtree_files_df[c.FILE_EXT].str.lstrip('.').str.upper()
        subtree_files_df = subtree_files_df.merge(ref_df[c.FILE_CATEGORY], how="left", left_on=c.FILE_EXT_UPPER, right_index=True)
        subtree_files_df[c.FILE_CATEGORY] = subtree_files_df[c.FILE_CATEGORY].fillna(FALLBACK_CATEGORY)

        if file_categories:
            subtree_files_df = subtree_files_df.loc[subtree_files_df[c.FILE_CATEGORY].isin(file_categories)]

        if subtree_files_df.empty:
            continue

        if is_reorganise:
            files_df = pd.concat([files_df, subtree_files_df], ignore_index=True)
            continue

        # Select depth to process
        try:
            by_depth = subtree_files_df.groupby([c.ROOT, c.FILE_DIR_DEPTH])[[c.FILE_PATH]].count()
            print(by_depth)
            user_depth = request_depth(by_depth.index.get_level_values(c.FILE_DIR_DEPTH))

            if user_depth is None:
                print("Directory skipped")
                continue
                
            subtree_files_df = subtree_files_df.loc[subtree_files_df[c.FILE_DIR_DEPTH].isin(list(range(user_depth + 1)))]
            files_df = pd.concat([files_df, subtree_files_df], ignore_index=True)

        except KeyboardInterrupt:
            print("Remaining directories skipped")
            break

    ensure_not_empty(files_df, name="files")

    # Pre-processing
    files_df[c.EXIF_ARGS] = "".join(EXIFTOOL_ARGS)
    files_df[c.DEST_ROOT] = dest_root
    files_df[c.DEST_INODE_DEV] = os.stat(dest_root).st_dev
    files_df[c.OS_STAT] = files_df[c.FILE_PATH].apply(os.stat).apply(stat_records, fields=["st_dev", "st_ino", "st_size", "st_mtime"])
    files_df = files_df.join(pd.json_normalize(files_df[c.OS_STAT]))
    files_df = files_df.rename(columns={"st_dev": c.INODE_DEV , "st_ino": c.INODE, "st_size": c.SIZE, "st_mtime": c.MODIFIED_AT})
    files_df[c.FILE_NAME_LOWER] = files_df[c.FILE_NAME].str.lower()
    files_df[c.FILE_NAME_NUM] = files_df.groupby(c.FILE_NAME_LOWER).cumcount().astype(str).replace("0", pd.NA)
    files_df[c.DEST_FILE_NAME] = (files_df[c.FILE_STEM] + "_" + files_df[c.FILE_NAME_NUM] + files_df[c.FILE_EXT]).fillna(files_df[c.FILE_NAME])
    files_df[c.FILE_ID] = files_df[c.INODE_DEV].astype(str) + files_df[c.INODE].astype(str)
    files_df = files_df.set_index(c.FILE_ID, drop=False)

    # Identify new and changed files
    in_cache = register.data.loc[register.data.index.intersection(files_df.index)]
    date_match = files_df[c.MODIFIED_AT].eq(in_cache[c.MODIFIED_AT])
    size_match = files_df[c.SIZE].eq(in_cache[c.SIZE])
    args_match = files_df[c.EXIF_ARGS].eq(in_cache[c.EXIF_ARGS])
    found = date_match | size_match | args_match # True for cached and unchanged
    print(bool_summary(found, desc="Check cache", label={True: "found", False: "not found"}))

    if not found.all():

        # Extract exif metadata
        files_to_exif = files_df.loc[~found, c.FILE_PATH].to_list()
        exif_results = list(tqdm(exif.extract(files_to_exif, args=EXIFTOOL_ARGS), total=len(files_to_exif), desc="Extract EXIF", bar_format=tqdm_bar()))
        exif_df = pd.DataFrame(exif_results).rename(columns={"SourceFile": c.FILE_PATH})
        exif_df[c.FILE_PATH] = exif_df[c.FILE_PATH].apply(os.path.normpath)
        exif_df = exif_df.merge(files_df[[c.FILE_ID, c.FILE_PATH]], how="left", on=c.FILE_PATH).set_index(c.FILE_ID)
        print(bool_summary(exif_df[c.FILE_PATH].notna()))

        # Update cache
        new = exif_df.index.difference(in_cache.index)
        updated = exif_df.index.intersection(in_cache.index)
        register.add(files_df.loc[new, register.data.columns]).update(files_df.loc[updated, register.data.columns]) # ensure dtype alignment
        metadata.add(exif_df.loc[new]).update(exif_df.loc[updated]) # ensure dtype alignment

    # Enrich files with exif metadata
    metadata_cols = metadata_filter.select(metadata.data.columns)
    files_df = files_df.merge(metadata.data[metadata_cols], how="left", left_index=True, right_index=True)
    files_df = files_df.dropna(axis=1)

    # Resolve dest dir schema
    subsets = []
    date_parser = DateParser()
    for cat, subset_df in files_df.groupby(c.FILE_CATEGORY):
        required_dims = [dim for dim, enabled in dir_structure.get(cat, {}).items() if enabled]
        for dim in required_dims:
            feature = subset_df.get(dim, pd.Series())
            if feature.empty:
                if dim == c.FILE_HASH_DUP_LABEL:
                    subset_df[c.SIZE_DUP] = subset_df[c.SIZE].duplicated(keep=False)
                    subset_df[c.FILE_HASH] = subset_df.loc[subset_df[c.SIZE_DUP], c.FILE_PATH].apply(calc_file_hash)
                    subset_df[c.FILE_HASH_DUP] = subset_df.loc[subset_df[c.SIZE_DUP], c.FILE_HASH].duplicated(keep="first")
                    subset_df[c.FILE_HASH_DUP_LABEL] = subset_df[c.FILE_HASH_DUP].map({True: "dup", False: "unique"}).fillna("unique")
                elif dim == c.EARLIEST_YEAR:
                    # Select date columns
                    dt_cols = subset_df.columns[subset_df.columns.str.contains('|'.join([*CREATE_DT_KW, *ACCESS_DT_KW, *MODIFY_DT_KW]), case=False)]
                    # Cast and normalize date columns
                    subset_df[dt_cols] = subset_df[dt_cols].astype(str).replace([*DT_NULLS, ''], np.nan)
                    # Convert date strings into timezone naive datetime object
                    for dt_col in dt_cols:
                        subset_df[dt_col] = pd.to_datetime(
                            subset_df[dt_col]
                            .str.removesuffix('Z')
                            .str.removesuffix('--200')
                            .str.removeprefix("D:")
                            .str.replace('T', ' ')
                            .dropna()
                            .apply(date_parser.parse)
                        )
                    # Define earliest year
                    subset_df[c.EARLIEST_YEAR] = subset_df[dt_cols].min(axis=1).dt.year
                elif dim == c.COUNTRY:
                    mask = subset_df[c.EXIF_GPS_LAT].notna() & subset_df[c.EXIF_GPS_LONG].notna()
                    mask_index = mask.index[mask]
                    subset_df[c.LAT_LONG] = pd.Series(zip(subset_df.loc[mask, c.EXIF_GPS_LAT], subset_df.loc[mask, c.EXIF_GPS_LONG]), index=mask_index)
                    subset_df[c.GEO_DATA] = pd.Series(rg.search(subset_df.loc[mask, c.LAT_LONG].tolist(), mode=1, verbose=False), index=mask_index)
                    subset_df[c.COUNTRY] = subset_df[c.GEO_DATA].str.get("cc")
                elif dim == c.WORKSHEETS_COUNT:
                    mask = subset_df[c.XML_HEADING_PAIRS].notna()
                    subset_df[c.XML_HEADING_PAIRS] = subset_df.loc[mask, c.XML_HEADING_PAIRS].apply(lambda pairs: dict(zip(pairs[::2], pairs[1::2])))
                    subset_df[c.WORKSHEETS_COUNT] = pd.json_normalize(subset_df.loc[mask, c.XML_HEADING_PAIRS]).filter(items=["Листы", "Worksheets"]).sum(axis=1)
                else:
                    raise ValueError(f"Calculation logic is absent for {dim}")
        # Build destination file path
        subset_df[c.DEST_FILE_PATH] = (
            subset_df[[c.DEST_ROOT, c.FILE_CATEGORY, *required_dims, c.DEST_FILE_NAME]]
            .apply(lambda parts: os.sep.join(parts.dropna().astype(str)), axis=1)
        )
        subsets.append(subset_df)
    # Assemble files dataframe
    files_df = pd.concat(subsets)

    # Run operation pipeline
    execute_op(files_df, register, metadata, op_func, timestamp)
    # Save summary
    save_summary(files_df, timestamp)

###############################
############# MAIN ############
###############################

def main():
    parser = argparse.ArgumentParser(description="File organiser")
    subparsers = parser.add_subparsers(dest="command", required=True, help="Select mode")

    # load ref data
    ref_data = pd.read_csv(EXT_TO_CATEGORY_PATH, encoding="cp852") # review  ecnoding issue
    file_categories = sorted(ref_data[c.FILE_CATEGORY].unique())

    # organise command
    org = subparsers.add_parser("organise")
    org.add_argument("--src", required=True, nargs="+", help="Source directories")
    org.add_argument("--dest", required=True, help="Destination directory")
    org.add_argument("--op", choices=OPERATIONS, default="copy")
    org.add_argument("--cat", choices=file_categories, nargs="+", default=None, help="Select file category")
    org.add_argument("--clear", action="store_true", help="Clear cache tables")

    # reorganise command
    reorg = subparsers.add_parser("reorganise")
    reorg.add_argument("--dir_path", required=True, help="Directory to reorganise in place")
    reorg.add_argument("--clear", action="store_true", help="Clear cache tables")

    # restore command
    res = subparsers.add_parser("restore")
    res.add_argument("--run_id", help="Data for restore")
    res.add_argument("--last", action="store_true", help="Restore from last run")
    res.add_argument("--op", choices=OPERATIONS, default="move")

    args = parser.parse_args()

    # prepare config
    json_loader = JSONLoader(orient="index")
    json_writer = JSONWriter(orient="index", force_ascii=False)

    config = Config(
        register=Cache(path=REGISTER_PATH, writer=json_writer, loader=json_loader, schema=REGISTRY_SCHEMA),
        metadata=Cache(path=METADATA_PATH, writer=json_writer, loader=json_loader, schema=None),
        ref=ref_data,
        exif=Exif(path=EXIFTOOL_PATH, encoding=EXIFTOOL_ENCODING, batch_size=EXIFTOOL_BATCH_SIZE),
        csv_writer=CSVWriter(encoding="utf-8-sig"),
        dir_structure=load_json(DIR_STRUCTURE_PATH),
    )

    if args.command == "organise":
       organise(
            src_roots=args.src,
            dest_root=args.dest,
            config=config,
            op_name=args.op,
            file_categories=args.cat,
            clear_cache=args.clear,
        )
    elif args.command == "reorganise":
        reorganise(
            dir_path=args.dir_path,
            config=config,
            clear_cache=args.clear,
        )
    elif args.command == "restore":
        restore(
            run_id=latest_run_id() if args.last else args.run_id,
            op_name=args.op,
            config=config
        )
    else:
        print(args.command)

if __name__ == "__main__":
    main()
    