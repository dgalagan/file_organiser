import datetime as dt
import string
from typing import ClassVar

PATTERN_TABLE = str.maketrans(
    string.ascii_letters+string.digits,
    'l' * len(string.ascii_letters) + 'd' * len(string.digits)
)
DT_NULLS = [
    "0000:00:00 00:00:00",
    "0000:01:01 00:00:00",
    "1980:00:00 00:00:00",
    "1980:01:01 00:00:00",
    "2008:00:00",
    "2009:00:00",
    "2010:00:00",
    "2011:00:00",
]

class DateParser:
    DT_FORMAT_BY_PATTERN: ClassVar[dict[str, str]] = {
        "dddd":                             "%Y",
        "dddddddd":                         "%Y%m%d",
        "dddd:dd:dd":                       "%Y:%m:%d",
        "dddddddddddddd":                   "%Y%m%d%H%M%S",
        "dddd:dd:dd dd:dd:dd":              "%Y:%m:%d %H:%M:%S",
        "dddd:dd:dd dd:dd+dd:dd":           "%Y:%m:%d %H:%M%z",
        "dddd:dd:dd dd:dd-dd:dd":           "%Y:%m:%d %H:%M%z",
        "dddd:dd:dd dd:dd:dd+dd:dd":        "%Y:%m:%d %H:%M:%S%z",
        "dddd:dd:dd dd:dd:dd-dd:dd":        "%Y:%m:%d %H:%M:%S%z",
        "dddd-dd-dd dd:dd:dd+dd:dd":        "%Y-%m-%d %H:%M:%S%z",
        "dddd-dd-dd dd:dd:dd-dd:dd":        "%Y-%m-%d %H:%M:%S%z",
        "dddd:dd:dd dd:dd:dd.d":            "%Y:%m:%d %H:%M:%S.%f",
        "dddd:dd:dd dd:dd:dd.dd":           "%Y:%m:%d %H:%M:%S.%f",
        "dddd:dd:dd dd:dd:dd.ddd":          "%Y:%m:%d %H:%M:%S.%f",
        "dddd:dd:dd dd:dd:dd.dddd":         "%Y:%m:%d %H:%M:%S.%f",
        "dddd:dd:dd dd:dd:dd.ddddd":        "%Y:%m:%d %H:%M:%S.%f",
        "dddd:dd:dd dd:dd:dd.dddddd":       "%Y:%m:%d %H:%M:%S.%f",
        "dddd:dd:dd dd:dd:dd.d+dd:dd":      "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.dd+dd:dd":     "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.ddd+dd:dd":    "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.dddd+dd:dd":   "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.ddddd+dd:dd":  "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.dddddd+dd:dd": "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.d-dd:dd":      "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.dd-dd:dd":     "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.ddd-dd:dd":    "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.dddd-dd:dd":   "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.ddddd-dd:dd":  "%Y:%m:%d %H:%M:%S.%f%z",
        "dddd:dd:dd dd:dd:dd.dddddd-dd:dd": "%Y:%m:%d %H:%M:%S.%f%z",
    }

    def __init__(self):
        self.failed: list[str] = []

    def parse(self, dt_str: str) -> dt.datetime | None:
        
        if not isinstance(dt_str, str):
            return None
        
        dt_format = self.DT_FORMAT_BY_PATTERN.get(dt_str.translate(PATTERN_TABLE))

        try:
            # timezone naive
            return dt.datetime.strptime(dt_str, dt_format).replace(tzinfo=None)
        except (ValueError, TypeError):
            self.failed.append(dt_str)
            return None