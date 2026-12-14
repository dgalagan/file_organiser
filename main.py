import argparse
from cli.components import bool_summary, tqdm_bar
from settings.constants import OUTPUT_DIR_PATH, REGISTER_PATH, METADATA_PATH, EXT_TO_CATEGORY_PATH, DIR_STRUCTURE_PATH
from core.cache import Cache
from core.col_names import ColNames, dest, label, dup
from core.col_filter_presets import  metadata_filter, date_filter
from core.dir_tree import DirTree
from core.parser import DateParser
from core.exif import Exif
from core.pipelines import add_unique_filename, add_file_path, add_os_stat, add_file_id, assemble_dest_dir, add_image_country, add_n_worksheets, add_earliest_year, add_duplicate_check, add_labels, add_file_hash
from dataclasses import dataclass
from dataframe.predicate import Condition, And
from dataframe.write import CSVWriter, JSONWriter
from dataframe.load import JSONLoader
import time
import os
import pandas as pd
from reverse_geocoder import RGeocoder
from tqdm import tqdm
from utils.checks import ensure_not_empty, ensure_valid, ensure_drive_space
from utils.prompts import request_move_approval, request_depth
from utils.path import  path_depth, depth_from_path, move, copy, remove_dir, get_parents, parse_filename
from utils.json import load_json, save_json

###############################
############ TO-DO ############
###############################

# src_roots=["D:\\HDD Data\\Ciklum", "D:\\OneDrive", "D:\\HDD Data", "D:\\OneDrive\\Desktop\\Books", "D:\\HDD Data\\Ciklum\\Adidas", "D:\\HDD Data\\CurriculumVitae", "D:\\HDD Data\\OTHER", "D:\\HDD Data\\OTHER\\Flashka 2\\ТПК2\\Презентации\\Рассылка на КОК"],

# [info] with shutil.copy2 atime and ctime updated, mtime preserved
# [info] CacheKey blends inodedev, inode
# [info] File Category becomes primary key and will be used as base dir hierarchy dimension under which all other dimensions will be stored
# [info] level-position on the global ruler (levels from drive)
# [info] depth- subtree depth below dir (dir itself = 0)

# [scan_directories] instead of os.walk(), create recursion based on os.scandir()
# [scan_directories] try while loop / stack approach
# [df] rename Predicate class into RowMask or RowFilter, remove where from Compute and Transform
# [df] develop partial hash function
# [df] in Combined filter if selected empty return AllCols
# [df] ensure coherence of dtypes between different steps in df processing
# [df] check read csv encoding cp852 for ref table read

# add
# [Category 1]
#   |__FileHashDupLabel
#      |__EarliestYear
#         |__Category Specific Dim
# [Category 2]
#   |__FileHashDupLabel
#      |__EarliestYear
#         |__Category Specific Dim

EXIFTOOL_PATH = "D:/Development/Software/Projects/file_organiser/bin/exif/exiftool(-k).exe"
EXIFTOOL_ARGS = ["-j", "-G", "-all", "--File:Directory"]
EXIFTOOL_ENCODING = "utf-8"
EXIFTOOL_BATCH_SIZE = 50

FALLBACK_CATEGORY = "Other"

OPERATIONS = {"copy": copy, "move": move}
REGISTRY_SCHEMA = {
    ColNames.INODE_DEV: "int64",
    ColNames.ROOT: "str",
    ColNames.FILE_PATH: "str",
    ColNames.MODIFIED_AT: "float64",
    ColNames.SIZE: "int64",
    ColNames.EXIF_ARGS: "str"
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

def collect_parents(paths: list[str]) -> dict[str: list[str]]:
    return {path: [parent for parent in get_parents(path) if parent in paths] for path in paths}

def collect_intermediate_dirs(files_df: pd.DataFrame) -> list[str]:
    rm_input = zip(files_df[ColNames.ROOT], files_df[ColNames.FILE_PATH])
    intermediate_dirs = {parent_dir for root_dir, file_path in rm_input for parent_dir in get_parents(file_path, root_dir)}
    return sorted(intermediate_dirs, key=path_depth, reverse=True)

def remove_intermediate_dirs(dir_paths: list[str]) -> pd.Series:
    rm_results = {dir_path: remove_dir(dir_path) for dir_path in tqdm(dir_paths, desc="Remove dirs", bar_format=tqdm_bar())}
    return pd.Series(rm_results, dtype=bool)

def save_op_report(files_df: pd.DataFrame, timestamp) -> None:
    files_df = files_df.dropna(axis="columns", how="all")
    report_path = os.path.join(OUTPUT_DIR_PATH, f"{timestamp}{os.sep}organise.csv") # distinguish between restore and organise
    CSVWriter(encoding="utf-8-sig").save(files_df, report_path)
    print(f"Summary saved -> {report_path}")

def execute_op(files_df: pd.DataFrame, op_name: str) -> pd.Series:
    op_func = OPERATIONS[op_name]
    op_input = zip(files_df.index, files_df[ColNames.FILE_PATH], files_df[dest(ColNames.FILE_PATH)])
    op_results = {
        idx: op_func(src_path, dest_path)
        for idx, src_path, dest_path in tqdm(
            op_input,
            total=len(files_df.index),
            desc=op_name.capitalize(),
            bar_format=tqdm_bar()
        )
    }
    return pd.Series(op_results, dtype=bool)

def run_op_pipeline(files_df: pd.DataFrame, register: Cache, metadata: Cache, op_name: str, timestamp) -> None:
    # needed columns: 
    # ColNames.ROOT, ColNames.INODE_DEV, dest(ColNames.ROOT), dest(ColNames.INODE_DEV)
    # ColNames.FILE_ID, ColNames.FILE_PATH, dest(ColNames.FILE_PATH), ColNames.SIZE

    dest_root = files_df[dest(ColNames.ROOT)].iloc[0]

    if op_name == "move":
        # Propmt user approval
        request_move_approval()
        # Check available space on the destination drive
        cross_drive = files_df[ColNames.INODE_DEV] != files_df[dest(ColNames.INODE_DEV)]
        required_bytes = files_df.loc[cross_drive, ColNames.SIZE].sum()
        ensure_drive_space(dest_root, required_bytes)
    elif op_name == "copy":
        # Check available space on the destination drive
        required_bytes = files_df[ColNames.SIZE].sum()
        ensure_drive_space(dest_root, required_bytes)

    # Execute operation
    op_results = execute_op(files_df, op_name)
    print(bool_summary(op_results, label={True: "done", False: "failed"}))
    files_df = files_df.loc[op_results]
    files_df = add_os_stat(src_col=dest(ColNames.FILE_PATH), stat_to_dest_cols={"st_ino": dest(ColNames.INODE)}).run(files_df)
    files_df = add_file_id([dest(ColNames.INODE_DEV), dest(ColNames.INODE)], dest(ColNames.FILE_ID)).run(files_df)

    if op_name == "move":
        
        # Collect dirs
        dir_paths = collect_intermediate_dirs(files_df)
        # Remove empty intermediate dirs
        rm_results = remove_intermediate_dirs(dir_paths)
        print(bool_summary(rm_results, label={True: "done", False: "failed"}))

        # Log source root and path
        move_history = load_json("cache\\move_history.json")
        log_data = files_df[[dest(ColNames.FILE_ID), ColNames.INODE_DEV, ColNames.ROOT, ColNames.FILE_PATH]].set_index(dest(ColNames.FILE_ID))
        move_history[timestamp] = log_data.to_dict(orient="index")
        save_json(move_history, "cache\\move_history.json")
        # history.add(files_df[[dest(ColNames.FILE_ID), ColNames.ROOT, ColNames.FILE_PATH]].set_index(dest(ColNames.FILE_ID)))

        # Define clone and delete scope
        clone = cross_drive[op_results]
        delete = cross_drive[op_results]

    elif op_name == "copy":

        # Define clone and delete scope
        clone = pd.Series(True, index=files_df.index)
        delete = pd.Series(False, index=files_df.index)

    # Update cache
    for cache in (register, metadata):
        cache.clone(dict(zip(files_df.loc[clone, ColNames.FILE_ID], files_df.loc[clone, dest(ColNames.FILE_ID)])))
        cache.delete(files_df.loc[delete, ColNames.FILE_ID])

    # Update cloned entries
    cache_upd = files_df[[dest(ColNames.INODE_DEV), dest(ColNames.ROOT), dest(ColNames.FILE_ID), dest(ColNames.FILE_PATH)]]
    cache_upd = cache_upd.rename(columns={col: col.removeprefix("Dest") for col in cache_upd.columns}).set_index(ColNames.FILE_ID)
    register.update(cache_upd)
    metadata.update(cache_upd[[ColNames.FILE_PATH]])

    # Save cache
    register.save(dropna=False)
    metadata.save(dropna=True)

    # Save summary
    save_op_report(files_df, timestamp)

###############################
####### FUNCTIONALITY #########
###############################

def reorganise(
        dir_path: str,
        config: Config,
        clear_cache: bool = False
     )-> None:
    return organise(
        src_roots=[dir_path],
        dest_root=dir_path,
        op_name="move",
        config=config,
        clear_cache=clear_cache
    )

def restore(
        run_id: str,
        op_name: str,
        config: Config,
    ) -> None:

    print(f"{op_name.upper()} FILES")

    # Record start timestamp in nanoseconds
    timestamp = time.time_ns()
    
    # Validate that the requested operation is supported
    ensure_valid(op_name, OPERATIONS)

    # Load cache
    register, metadata = config.register, config.metadata

    # if not os.path.exists(data_path):
    #     raise FileNotFoundError(f"Report not found: {data_path}")

    move_history = load_json("cache\\move_history.json")
    loaded_history = move_history.get(run_id, {})

    ensure_not_empty(loaded_history, name="files")    

    files_df = pd.DataFrame().from_dict(loaded_history, orient="index")
    files_df = files_df.rename(columns={col:dest(col) for col in files_df.columns})
    files_df = files_df.join(register.data, how="left")
    files_df = files_df.reset_index(names=[ColNames.FILE_ID])

    # Run operation pipeline
    run_op_pipeline(files_df, register, metadata, op_name, timestamp)

def organise(
        src_roots: list[str],
        dest_root: str,
        op_name: str,
        config: Config,
        file_categories: None | list[str] = None,
        clear_cache: bool = False,
    ) -> None:
    
    # implement category consistency check
    
    print(f"{op_name.upper()} FILES")

    # Record start timestamp in nanoseconds
    timestamp = time.time_ns()
    
    # Validate that the requested operation is supported
    ensure_valid(op_name, OPERATIONS)

    # Load cache
    register, metadata = config.register, config.metadata
    # Clear cache tables if requested
    if clear_cache:
        metadata.clear()
        register.clear()
    # Load external service
    exif = config.exif
    # Load dir schema
    dir_structure = config.dir_structure
    ref_df = config.ref.set_index(ColNames.FILE_EXT)

    # Normalize incoming paths
    src_roots = list(set(os.path.normpath(src_root) for src_root in src_roots))
    dest_root = os.path.normpath(dest_root)
    is_reorganise = src_roots == [dest_root]
    
    # Relate the source dirs to each other by their paths alone: going up a path
    # needs no disk access, while finding children would require walking the disk.
    # Each source dir maps to its ancestors among the source dirs, nearest first.
    parents_lookup: dict[str, list[str]] = collect_parents(src_roots)
    root_trees: dict[str, DirTree] = {src_root: DirTree(src_root) for src_root, parents in parents_lookup.items() if not parents}
    ordered = {path: parents for path, parents in sorted(parents_lookup.items(), key=lambda parents: parents[0])}

    files_df = pd.DataFrame()
    for path, parents in ordered.items():
        root = parents[-1] if parents else path
        tree = root_trees[root]

        subtree_files = tree.subtree_files(path)
        subtree_files_df = pd.DataFrame(subtree_files, columns=[ColNames.FILE_PATH])
        subtree_files_df = subtree_files_df.loc[~subtree_files_df[ColNames.FILE_PATH].isin(files_df.get(ColNames.FILE_PATH, pd.Series()))]
        subtree_files_df[ColNames.ROOT] = path
        subtree_files_df[ColNames.FILE_DIR_PATH] = subtree_files_df[ColNames.FILE_PATH].apply(os.path.dirname)
        subtree_files_df[ColNames.FILE_DIR_DEPTH] = subtree_files_df[ColNames.FILE_PATH].apply(lambda filepath: depth_from_path(filepath, path))
        subtree_files_df[ColNames.FILE_NAME] = subtree_files_df[ColNames.FILE_PATH].apply(os.path.basename)
        subtree_files_df[ColNames.FILE_EXT] = subtree_files_df[ColNames.FILE_PATH].apply(lambda filepath: parse_filename(os.path.basename(filepath))[1].upper())
        subtree_files_df = subtree_files_df.merge(ref_df[ColNames.FILE_CATEGORY], how="left", left_on=ColNames.FILE_EXT, right_index=True)
        subtree_files_df[ColNames.FILE_CATEGORY] = subtree_files_df[ColNames.FILE_CATEGORY].fillna(FALLBACK_CATEGORY)

        if file_categories:
            subtree_files_df = subtree_files_df.loc[subtree_files_df[ColNames.FILE_CATEGORY].isin(file_categories)]

        if subtree_files_df.empty:
            continue

        if is_reorganise:
            files_df = pd.concat([files_df, subtree_files_df], ignore_index=True)
            continue

        # Select depth to process
        try:
            by_depth = subtree_files_df.groupby([ColNames.ROOT, ColNames.FILE_DIR_DEPTH])[ColNames.FILE_PATH].count()
            print(by_depth)
            user_depth = request_depth(by_depth.index.get_level_values(ColNames.FILE_DIR_DEPTH))

            if user_depth is None:
                print("Directory skipped")
                continue
                
            subtree_files_df = subtree_files_df.loc[subtree_files_df[ColNames.FILE_DIR_DEPTH].isin(list(range(user_depth + 1)))]
            files_df = pd.concat([files_df, subtree_files_df], ignore_index=True)

        except KeyboardInterrupt:
            print("Remaining directories skipped")
            break

    ensure_not_empty(files_df, name="files")

    # Save extensions under Other

    # Pre-processing
    files_df[ColNames.EXIF_ARGS] = "".join(EXIFTOOL_ARGS)
    files_df[dest(ColNames.ROOT)] = dest_root
    files_df = add_os_stat(
        src_col=dest(ColNames.ROOT),
        stat_to_dest_cols = {
            "st_dev": dest(ColNames.INODE_DEV),
        }
    ).run(files_df)
    files_df = add_os_stat(
        src_col=ColNames.FILE_PATH,
        stat_to_dest_cols={
            "st_dev": ColNames.INODE_DEV,
            "st_ino": ColNames.INODE,
            "st_size": ColNames.SIZE,
            "st_mtime": ColNames.MODIFIED_AT,
        }
    ).run(files_df)
    files_df = add_file_id([ColNames.INODE_DEV, ColNames.INODE], ColNames.FILE_ID).run(files_df)
    files_df = files_df.set_index(ColNames.FILE_ID, drop=False)

    # Identify new and changed files
    in_cache = register.data.loc[register.data.index.intersection(files_df.index)]
    date_match = files_df[ColNames.MODIFIED_AT].eq(in_cache[ColNames.MODIFIED_AT])
    size_match = files_df[ColNames.SIZE].eq(in_cache[ColNames.SIZE])
    args_match = files_df[ColNames.EXIF_ARGS].eq(in_cache[ColNames.EXIF_ARGS])
    found = date_match | size_match | args_match # True for cached and unchanged
    print(bool_summary(found, desc="Check cache", label={True: "found", False: "not found"}))

    if not found.all():

        # Extract exif metadata
        files_to_exif = files_df.loc[~found, ColNames.FILE_PATH].to_list()
        exif_results = list(tqdm(exif.extract(files_to_exif, args=EXIFTOOL_ARGS), total=len(files_to_exif), desc="Extract EXIF", bar_format=tqdm_bar()))
        exif_df = pd.DataFrame(exif_results).rename(columns={"SourceFile":ColNames.FILE_PATH})
        exif_df[ColNames.FILE_PATH] = exif_df[ColNames.FILE_PATH].apply(os.path.normpath)
        exif_df = exif_df.merge(files_df[[ColNames.FILE_ID, ColNames.FILE_PATH]], how="left", on=ColNames.FILE_PATH).set_index(ColNames.FILE_ID)
        print(bool_summary(exif_df[ColNames.FILE_PATH].notna()))
        
        # Update cache
        new = exif_df.index.difference(in_cache.index)
        updated = exif_df.index.intersection(in_cache.index)
        register.add(files_df.loc[new, register.data.columns])
        metadata.add(exif_df.loc[new])
        register.update(files_df.loc[updated, register.data.columns]) # ensure dtype alignment
        metadata.update(exif_df.loc[updated]) # ensure dtype alignment

    # Enrich files with exif metadata
    metadata_cols = metadata_filter.select(metadata.data.columns)
    files_df = files_df.merge(metadata.data[metadata_cols], how="left", left_index=True, right_index=True)
    # files_df = files_df.merge(ref_df[ColNames.FILE_CATEGORY], how="left", left_on=ColNames.EXIF_FILE_EXT, right_index=True)
    # files_df[ColNames.FILE_CATEGORY] = files_df[ColNames.FILE_CATEGORY].fillna(FALLBACK_CATEGORY)

    # Resolve dest dir schema
    subsets = []
    for cat, subset_df in files_df.groupby(ColNames.FILE_CATEGORY):
        required_dims = [dim for dim, enabled in dir_structure.get(cat, {}).items() if enabled]
        for dim in required_dims:
            feature = subset_df.get(dim, pd.Series())
            if feature.empty:
                if dim == label(dup(ColNames.FILE_HASH)):
                    dup_size = dup(ColNames.SIZE)
                    dup_hash = dup(ColNames.FILE_HASH)

                    subset_df = add_duplicate_check(ColNames.SIZE, dup_size, keep=False).run(subset_df)
                    subset_df = add_file_hash(ColNames.FILE_PATH, ColNames.FILE_HASH, cond=Condition(dup_size, "eq", True)).run(subset_df)
                    subset_df = add_duplicate_check(ColNames.FILE_HASH, dup_hash, keep="first", cond=Condition(dup_size, "eq", True)).run(subset_df)
                    subset_df = add_labels(dim, {"dup": Condition(dup_hash, "eq", True), "unique": Condition(dup_hash, "ne", True)}).run(subset_df)
                elif dim == ColNames.EARLIEST_YEAR:
                    date_cols = date_filter.select(subset_df.columns)
                    subset_df = add_earliest_year(date_cols, dim, DateParser()).run(subset_df)
                elif dim == ColNames.IMAGE_COUNTRY:
                    subset_df = add_image_country([ColNames.EXIF_GPS_LATITUDE, ColNames.EXIF_GPS_LONGITUDE], dim, RGeocoder(mode=1, verbose=False)).run(subset_df)
                elif dim == ColNames.WORKSHEETS_COUNT:
                    subset_df = add_n_worksheets([ColNames.XML_HEADING_PAIRS], dim).run(subset_df)
                else:
                    raise ValueError(f"Calculation logic is absent for {dim}")
        subset_df = assemble_dest_dir([dest(ColNames.ROOT), ColNames.FILE_CATEGORY, *required_dims], dest(ColNames.FILE_DIR_PATH)).run(subset_df)
        subsets.append(subset_df)
    files_df = pd.concat(subsets)

    # Assemble dest file path
    files_df = add_unique_filename(ColNames.FILE_NAME, dest(ColNames.FILE_NAME)).run(files_df)
    files_df = add_file_path([dest(ColNames.FILE_DIR_PATH), dest(ColNames.FILE_NAME)], dest(ColNames.FILE_PATH)).run(files_df)

    # Remove empty dirs
    collected_dirs = set()
    for root, filedirs in files_df.groupby(ColNames.ROOT)[ColNames.FILE_DIR_PATH].apply(set).items():
        collected_dirs.update(filedirs)
        collected_dirs.update(parent for filedir in filedirs for parent in get_parents(filedir, root))

    # Run operation pipeline
    run_op_pipeline(files_df, register, metadata, op_name, timestamp)

###############################
############# MAIN ############
###############################

def main():
    parser = argparse.ArgumentParser(description="File organiser")
    subparsers = parser.add_subparsers(dest="command", required=True, help="Select mode")

    # load ref data
    ref_data = pd.read_csv(EXT_TO_CATEGORY_PATH, encoding="cp852") # review  ecnoding issue
    file_categories = sorted(ref_data[ColNames.FILE_CATEGORY].unique())

    # organise command
    org = subparsers.add_parser("organise")
    org.add_argument("--op", choices=OPERATIONS, default="copy")
    org.add_argument("--src", required=True, nargs="+", help="Source directories")
    org.add_argument("--dest", required=True, help="Destination directory")
    org.add_argument("--cat", choices=file_categories, nargs="+", default=None, help="Select file category")
    org.add_argument("--clear", action="store_true", help="Clear cache tables")

    # reorganise command
    reorg = subparsers.add_parser("reorganise")
    reorg.add_argument("--dir_path", required=True, help="Directory to reorganise in place")
    reorg.add_argument("--clear", action="store_true", help="Clear cache tables")

    # restore command
    res = subparsers.add_parser("restore")
    res.add_argument("--op", choices=OPERATIONS, default="copy")
    res.add_argument("--run_id", help="Data for restore")
    res.add_argument("--last", action="store_true", help="Restore from last run")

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
            op_name=args.op,
            config=config,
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