from cli.components import Colored, Ansi
from cli.tokens import Icon
import pandas as pd
import sys

WARNING_ICON = Colored(text=Icon.WARNING, color_code=Ansi.YELLOW)
PROMPT_ICON = Colored(text=Icon.GREATERTHAN, color_code=Ansi.CYAN)

def invalid_input() -> str:
    return "Invalid input"

def request_move_approval() -> None:
    response = input(f"{WARNING_ICON} Source files will be permanently deleted\n{" " * len(WARNING_ICON)}\\__Proceed? [y/N]: ").strip().lower()
    if response != 'y':
        sys.exit(0)


def request_depth(depths: list[int]) -> int | None:
    min_depth = min(depths)
    max_depth = max(depths)

    while True:
        try:
            processing_depth = input(f"{PROMPT_ICON} Select target depth (blank-skip, Ctrl+C-skip all):")
            if processing_depth == "":
                return None
            processing_depth = int(processing_depth)
            if min_depth <= processing_depth <= max_depth:
                return processing_depth
            print(f"Depth must be a number between {min_depth} to {max_depth}")
            continue
        except ValueError:
            print(f"Depth must be a number between {min_depth} to {max_depth}")
            continue


# def request_depth(files_by_depth: dict[int, list[str]]) -> int | None:
#     for depth, filepaths in sorted(files_by_depth.items()):
#         print(f"Depth {depth}, # files {len(filepaths)}")

#     min_depth = min(files_by_depth.keys())
#     max_depth = max(files_by_depth.keys())
    
#     while True:
#         try:
#             processing_depth = input(f"{PROMPT_ICON} Select target depth (blank-skip, Ctrl+C-finish):")
#             if processing_depth == "":
#                 return None
#             processing_depth = int(processing_depth)
#             if min_depth <= processing_depth <= max_depth:
#                 return processing_depth
#             print(f"Depth must be a number between {min_depth} to {max_depth}")
#             continue
#         except ValueError:
#             print(f"Depth must be a number between {min_depth} to {max_depth}")
#             continue