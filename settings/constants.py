import os

##### PROJECT ROOT #####
PROJECT_ROOT = "D:\\Development\\Software\\Projects\\file_organiser"

##### PROJECT DIRS #####
CACHE_DIR = "cache"
SETTINGS_DIR = "settings"
OUTPUT_DIR = "output"

##### PROJECT FILES ####
EXT_INFO = "ext_info.csv"
CACHE_METADATA = "metadata.json"
CACHE_REGISTER = "register.json"
DIR_STRUCTURE = "dir_structure.json"

# --- Lookups ---
METADATA_PATH = os.path.join(PROJECT_ROOT, CACHE_DIR, CACHE_METADATA)
REGISTER_PATH = os.path.join(PROJECT_ROOT, CACHE_DIR, CACHE_REGISTER)
EXT_INFO_PATH = os.path.join(PROJECT_ROOT, SETTINGS_DIR, EXT_INFO)
DIR_STRUCTURE_PATH = os.path.join(PROJECT_ROOT, SETTINGS_DIR, DIR_STRUCTURE)
OUTPUT_DIR_PATH = os.path.join(PROJECT_ROOT, OUTPUT_DIR)