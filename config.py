import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent

SEND_TOPIC = "proj/send"
ECHO_TOPIC = "proj/echo"


@dataclass
class Config:
    host: str
    port: int
    cloud: bool = False

    @classmethod
    def load_config(cls, cloud: bool = False) -> "Config":
        path = BASE_DIR / (".env.cloud" if cloud else ".env.local")
        load_dotenv(path, override=True)
        return cls(
            host=os.getenv("HOST"),
            port=int(os.getenv("PORT")),
            cloud=cloud,
        )
