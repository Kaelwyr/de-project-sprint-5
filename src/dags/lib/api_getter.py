# api_getter.py
"""
Модуль для получения данных из API.
Параметры подключения передаются из DAG (через Airflow Variables).
"""

import logging
from typing import Any, Dict, Optional

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)


class api_request:
    """HTTP-клиент для работы с внутренним API."""

    def __init__(
        self,
        base_url: str,
        nickname: str,
        cohort: str,
        api_key: str,
        timeout: int = 30,
        max_retries: int = 3,
        backoff_factor: float = 0.5,
        default_headers: Optional[Dict[str, str]] = None,
    ) -> None:
        if not base_url:
            raise ValueError("base_url обязателен")
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.headers = {
            "X-Nickname": nickname,
            "X-Cohort": cohort,
            "X-API-KEY": api_key,
            "Accept": "application/json",
        }
        if default_headers:
            self.headers.update(default_headers)
        self.session = self._build_session(max_retries, backoff_factor)

    @staticmethod
    def _build_session(max_retries: int, backoff_factor: float) -> requests.Session:
        retry_strategy = Retry(
            total=max_retries,
            connect=max_retries,
            read=max_retries,
            status=max_retries,
            backoff_factor=backoff_factor,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset({"GET", "HEAD", "OPTIONS"}),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(
            max_retries=retry_strategy,
            pool_connections=10,
            pool_maxsize=10,
        )
        session = requests.Session()
        session.mount("http://", adapter)
        session.mount("https://", adapter)
        return session

    def get_data(self, endpoint: str, **params: Any) -> Any:
        url = "{}/{}".format(self.base_url, endpoint.lstrip("/"))
        logger.debug("GET %s params=%s", url, params)
        try:
            response = self.session.get(
                url, headers=self.headers, params=params, timeout=self.timeout,
            )
        except requests.RequestException as exc:
            logger.error("Ошибка запроса к %s: %s", url, exc)
            raise

        try:
            response.raise_for_status()
        except requests.HTTPError:
            logger.error(
                "HTTP %s от %s. Тело ответа: %.500s",
                response.status_code, url, response.text,
            )
            raise

        try:
            return response.json()
        except ValueError as exc:
            logger.error("Невалидный JSON от %s: %.500s", url, response.text)
            raise ValueError("Ответ от {} не является JSON".format(url)) from exc

    def close(self) -> None:
        self.session.close()

    def __enter__(self) -> "api_request":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()