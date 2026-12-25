from settings.col_names import ColNames
from dataframe.col_filter import NameFilter, KeywordFilter, CombinedFilter

CREATE_DT_KW: list[str] = ["createdate", "creationdate", "createddatetime", "datetimeoriginal", "datetimedigitized", "datetimecreated"]
ACCESS_DT_KW: list[str] = ["accessdate", "lastplayed", "lastprinted"]
MODIFY_DT_KW: list[str] = ["datemodify", "lastsaved", "lastupdated", "moddate", "modifydate", "metadatadate", "sourcemodified"]

create_dt = CombinedFilter(
    [
        # NameFilter([ColNames.ID3_YEAR, ColNames.EXE_TIMESTAMP, ColNames.XMP_TIMESTAMP, ColNames.PNG_DATETIME, ColNames.COMPOSITE_DATETIME, ColNames.QT_PURCHASE_DATE]),
        KeywordFilter(["createdate", "creationdate", "createddatetime", "datetimeoriginal", "datetimedigitized", "datetimecreated"]),
        # "encodingtime", "profiledatetime", "retaildate", "ripdate", "releasetime", "originalreleaseyear"
    ]
)
access_dt = KeywordFilter(["accessdate", "lastplayed", "lastprinted"])
modify_dt = KeywordFilter(["datemodify", "lastsaved", "lastupdated", "moddate", "modifydate", "metadatadate", "sourcemodified"])
date_filter = CombinedFilter([create_dt, access_dt, modify_dt])
registry_filter = NameFilter([ColNames.INODE_DEV, ColNames.ROOT, ColNames.FILE_PATH, ColNames.MODIFIED_AT, ColNames.SIZE, ColNames.EXIF_ARGS])
metadata_filter = CombinedFilter(
    [
        date_filter,
        NameFilter([ColNames.EXIF_FILE_EXT, ColNames.EXIF_MODEL, ColNames.EXIF_GPS_LAT, ColNames.EXIF_GPS_LONG, ColNames.XML_HEADING_PAIRS])
    ]
)
