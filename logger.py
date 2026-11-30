import csv
from dataclasses import astuple, dataclass, fields
from enum import StrEnum
from pathlib import Path


class EventType(StrEnum):
    SEND = "send"
    ARRIVAL = "arrival"


@dataclass
class Event:
    name: str
    seq: int
    event: EventType
    time_ns: int


HEADER = [f.name for f in fields(Event)]


class Logger:
    def __init__(self, path: str, run: str):
        self.path = path
        self.run = run
        self.file: Path = Path(path) / f"{run}.csv"

        self.file.parent.mkdir(parents=True, exist_ok=True)
        # "w" truncates any existing file, so every run starts clean
        with self.file.open("w", newline="") as f:
            csv.writer(f).writerow(HEADER)

    def log(self, event: Event) -> None:
        with self.file.open("a", newline="") as f:
            csv.writer(f).writerow(astuple(event))
