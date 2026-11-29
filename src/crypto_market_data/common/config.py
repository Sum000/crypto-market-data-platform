import os
from pathlib import Path
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(PROJECT_ROOT / ".env")

class Settings:

    def __init__(self):
        self.api_key = os.getenv("COINGECKO_API_KEY")

        self.base_url = os.getenv(
            "COINGECKO_BASE_URL",
            "https://api.coingecko.com/api/v3"
        )

        self.request_timeout = int(
            os.getenv("REQUEST_TIMEOUT", "30")
        )

        self.max_retries = int(
            os.getenv("MAX_RETRIES", "3")
        )

        self.log_level = os.getenv("LOG_LEVEL", "INFO") 


    def validate(self):

        if not self.api_key:
            raise ValueError("COINGECKO_API_KEY is missing")

        if self.request_timeout <= 0:
            raise ValueError("REQUEST_TIMEOUT must be positive")

        if self.max_retries < 0:
            raise ValueError("MAX_RETRIES can't be negative")


settings = Settings()
settings.validate()



