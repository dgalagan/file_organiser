# helpers
def add_prefix(name: str, prefix: str = '') -> str:
    return f"{prefix}{name}"
def add_suffix(name: str, suffix: str = '') -> str:
    return f"{name}{suffix}"

class ColNames:
    ROOT = "Root"
    DEST_ROOT = add_prefix(ROOT, "Dest")
    
    FILE_NAME = "FileName"
    DEST_FILE_NAME = add_prefix(FILE_NAME, "Dest")
    FILE_NAME_LOWER = add_suffix(FILE_NAME, "Lower")
    FILE_NAME_DUP = add_suffix(FILE_NAME, "Dup")
    FILE_NAME_NUM = add_suffix(FILE_NAME, "Num")

    FILE_STEM = "FileStem"

    FILE_EXT = "FileExt"
    FILE_EXT_UPPER = add_suffix(FILE_NAME, "Upper")

    SIZE = "Size"
    SIZE_DUP = add_suffix(SIZE, "Dup")

    INODE_DEV = "InodeDev"
    DEST_INODE_DEV = add_prefix(INODE_DEV, "Dest")

    INODE = "Inode"
    DEST_INODE = add_prefix(INODE, "Dest")

    FILE_HASH = "FileHash"
    FILE_HASH_DUP = add_suffix(FILE_HASH, "Dup")
    FILE_HASH_DUP_LABEL = add_suffix(FILE_HASH_DUP, "Label")

    EXIF_GPS_LAT = "EXIF:GPSLatitude"
    EXIF_GPS_LONG = "EXIF:GPSLongitude"
    LAT_LONG = "LatLong"
    GEO_DATA = "GeoData"
    COUNTRY = "Country"

    FILE_DIR_PATH = "FileDirPath"
    FILE_DIR_DEPTH = "FileDirDepth"
    FILE_PATH = "FilePath"
    OS_STAT = "StatObject"
    MODIFIED_AT = "ModifiedAt"
    INODE = "Inode"
    FILE_ID = "CacheKey"
    FILE_HASH = "FileHash"
    EXIF_ARGS = "ExifArgs"
    DEST_FILE_PATH = add_prefix(FILE_PATH, "Dest")
    DEST_FILE_DIR_PATH = add_prefix(FILE_DIR_DEPTH, "Dest")
    DEST_FILE_ID = add_prefix(FILE_ID, "Dest")


    # EXIF COLUMNS
    EXIF_FILE_EXT = "File:FileTypeExtension"
    EXIF_MODEL = "EXIF:Model"
    XML_HEADING_PAIRS = "XML:HeadingPairs"

    ID3_YEAR = "ID3:Year"
    EXE_TIMESTAMP = "EXE:TimeStamp"
    XMP_TIMESTAMP = "XMP:Timestamp"
    PNG_DATETIME = "PNG:ExifDateTime"
    COMPOSITE_DATETIME = "Composite:GPSDateTime"
    QT_PURCHASE_DATE = "QuickTime:PurchaseDate"

    # CALC COLUMNS
    CONSOLIDATED_EXT = "ConsolidatedExt"
    FILE_CATEGORY = "FileCategory"
    WORKSHEETS_COUNT = "WorksheetsCount"
    EARLIEST_YEAR = "EarliestYear"

