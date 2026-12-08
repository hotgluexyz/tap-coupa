"""REST client handling, including CoupaStream base class."""

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Tuple

import backoff
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from urllib3.exceptions import ProtocolError
from hotglue_singer_sdk.helpers.jsonpath import extract_jsonpath
from hotglue_singer_sdk.streams import RESTStream
from hotglue_singer_sdk.exceptions import RetriableAPIError
from hotglue_singer_sdk.tap_base import InvalidCredentialsError
from http.client import RemoteDisconnected
from requests.exceptions import ChunkedEncodingError
from tap_coupa.selected_filters import parse_coupa_selected_filters

logging.getLogger("backoff").setLevel(logging.CRITICAL)

# Default records per parallel page batch. For suppliers and other streams. Invoice stream has a config option.
_DEFAULT_PARALLEL_BATCH_SIZE = 1000


class RetriableInvalidCredentialsError(RetriableAPIError, InvalidCredentialsError):
    pass


class OAuth2Authenticator:
    """OAuth2 authenticator for Coupa API using client credentials flow."""

    def __init__(self, instance_name: str, client_id: str, client_secret: str, scope: str):
        if not client_id or not client_secret:
            raise InvalidCredentialsError("client_id and client_secret are required")
        self.instance_name = instance_name
        self.client_id = client_id
        self.client_secret = client_secret
        self.scope = scope
        self.token_url = f"https://{instance_name}.coupahost.com/oauth2/token"
        self._access_token = None
        self._token_expires_at = None
        self._token_lock = threading.Lock()

    def _token_is_valid(self) -> bool:
        return bool(
            self._access_token
            and self._token_expires_at
            and time.time() < self._token_expires_at - 60
        )

    def get_access_token(self) -> str:
        """Get access token, refreshing if necessary.

        Parallel page workers share this authenticator; the lock serializes
        check-and-refresh so only one token request is issued at a time.
        """
        if self._token_is_valid():
            return self._access_token

        with self._token_lock:
            if self._token_is_valid():
                return self._access_token

            headers = {
                "Content-Type": "application/x-www-form-urlencoded"
            }
            payload = {
                "client_id": self.client_id,
                "grant_type": "client_credentials",
                "scope": self.scope,
                "client_secret": self.client_secret,
            }

            try:
                response = requests.post(
                    self.token_url, headers=headers, data=payload, timeout=30
                )
            except Exception as e:
                logging.error(f"Exception during token request: {e}")
                raise InvalidCredentialsError(
                    f"Exception during OAuth2 token request: {e}"
                ) from e

            if response.status_code != 200:
                raise InvalidCredentialsError(
                    f"Failed to get OAuth2 token: {response.status_code} {response.text}"
                )

            token_data = response.json()
            self._access_token = token_data["access_token"]
            expires_in = token_data.get("expires_in", 3600)
            self._token_expires_at = time.time() + expires_in

            return self._access_token

    def authenticate_request(self, request: requests.PreparedRequest) -> None:
        """Authenticate the request by adding Bearer token to headers."""
        token = self.get_access_token()
        request.headers["Authorization"] = f"Bearer {token}"

    @property
    def auth_headers(self) -> Dict[str, str]:
        """Return authorization headers."""
        return {"Authorization": f"Bearer {self.get_access_token()}"}


class CoupaStream(RESTStream):
    """Coupa stream class."""

    records_jsonpath = "$[*]"

    def __init__(self, *args, **kwargs):
        """Initialize stream with custom connection pool settings."""
        super().__init__(*args, **kwargs)
        # Configure connection pool to support 15+ parallel workers
        # Increase pool connections and maxsize to accommodate parallel downloads
        adapter = HTTPAdapter(
            pool_connections=20,  # Number of connection pools to cache
            pool_maxsize=20,      # Maximum number of connections to save in the pool
            max_retries=Retry(total=3, backoff_factor=0.3)
        )
        self.requests_session.mount('https://', adapter)
        self.requests_session.mount('http://', adapter)
        self._authenticator: Optional[OAuth2Authenticator] = None

    def setup_selected_filters(self) -> None:
        """Parse selected-filters for this stream into ``_custom_filters`` (query param dict).

        Delegates to :func:`tap_coupa.selected_filters.parse_coupa_selected_filters`. On
        invalid clauses, wraps :class:`ValueError` with the stream name. An empty or
        non-applicable filter results in ``_custom_filters == {}`` (no extra query params).
        """
        if not self._selected_filters:
            return
        try:
            self._custom_filters = parse_coupa_selected_filters(self._selected_filters)
        except ValueError as e:
            raise ValueError(
                f"Invalid selected filters for stream '{self.name}': {e}"
            ) from e
        self.logger.info(
            "Coupa selected filter query params for stream '%s': %s",
            self.name,
            self._custom_filters,
        )

    @property
    def url_base(self) -> str:
        """Return the API URL root, configurable via tap settings."""
        instance_name = self.config["instance_name"]
        return f"https://{instance_name}.coupahost.com/api/"

    @property
    def authenticator(self) -> OAuth2Authenticator:
        """Return the stream-scoped OAuth2 authenticator (shared across parallel workers)."""
        if self._authenticator is None:
            # Support both 'scope' and 'related_scopes' for backward compatibility
            scope = self.config.get("scope") or self.config.get(
                "related_scopes", "core.common.read core.invoice.read"
            )
            self._authenticator = OAuth2Authenticator(
                instance_name=self.config["instance_name"],
                client_id=self.config["client_id"],
                client_secret=self.config["client_secret"],
                scope=scope,
            )
        return self._authenticator

    def get_url_params(
        self, context: Optional[dict], next_page_token: Optional[Any]
    ) -> Dict[str, Any]:
        """Return query parameters for the request: limit, offset, optional incremental filter.

        When ``_custom_filters`` is set (from selected-filters), merges those key-value pairs
        into the params (e.g. ``supplier[id][in]=...`` or equality on a field).
        """
        params: dict = {}
        params["limit"] = self.config.get("limit", 50)
        
        if next_page_token:
            params["offset"] = next_page_token
        else:
            params["offset"] = 0

        replication_key_value = None
        if self.replication_key:
            start_date = self.get_starting_timestamp(context)
            # Format date for API (use updated_at[gt] with underscore in URL)
            if start_date:
                # Use full ISO format with time
                replication_key_value = start_date.isoformat()
                params["updated_at[gt]"] = replication_key_value

        custom_filters = getattr(self, "_custom_filters", None)
        if custom_filters:
            params.update(custom_filters)

        # Log endpoint, offset, limit, and replication key value
        endpoint = f"{self.url_base}{self.path}"
        log_msg = f"Calling endpoint: {endpoint} with offset={params.get('offset')}, limit={params.get('limit')}"
        if replication_key_value:
            log_msg += f", {self.replication_key}={replication_key_value}"
            
        if custom_filters:
            log_msg += f", custom filters: {custom_filters}"
        self.logger.info(log_msg)

        return params

    def get_next_page_token(
        self, response: requests.Response, previous_token: Optional[Any]
    ) -> Optional[Any]:
        """Return a token for identifying next page or None if no more pages."""
        if response.status_code >= 400:
            return None

        # Parse response to check if there are more records
        try:
            records = list(extract_jsonpath(self.records_jsonpath, input=response.json()))
            limit = self.config.get("limit", 50)
            
            # If we got fewer records than the limit, we're done
            if len(records) < limit:
                return None

            if previous_token is None:
                next_offset = limit
            else:
                next_offset = previous_token + limit

            return next_offset
        except Exception:
            return None


    def parse_response(self, response: requests.Response) -> Iterable[dict]:
        """Parse the response and return an iterator of result rows."""
        yield from extract_jsonpath(self.records_jsonpath, input=response.json())

    @property
    def http_headers(self) -> dict:
        """Return headers dict to be used for HTTP requests."""
        result = self._http_headers
        result["Accept"] = "application/json"
        return result

    def validate_response(self, response: requests.Response) -> None:
        """Validate HTTP response."""
        content_type = response.headers.get("Content-Type", "").lower()
        body = response.text

        if response.status_code == 401:
            raise InvalidCredentialsError(
                f"Unauthorized: {response.status_code} {response.reason} at {self.path}"
            )
        elif 500 <= response.status_code < 600 or response.status_code in [429, 403, 104]:
            msg = (
                f"{response.status_code} Server Error: "
                f"{response.reason} for path: {self.path} "
                f"Full request url: {response.request.url} "
                f"Response: {body}"
            )
            raise RetriableInvalidCredentialsError(msg)
        elif 400 <= response.status_code < 500:
            # For 404, we might want to handle it gracefully for some endpoints
            if response.status_code == 404 and hasattr(self, "handle_404"):
                return
            msg = (
                f"{response.status_code} Client Error: "
                f"{response.reason} for path: {self.path} "
                f"Response: {body}"
            )
            raise InvalidCredentialsError(msg)
        
        # Only validate JSON if content-type suggests it
        if "json" in content_type:
            try:
                response.json()
            except Exception:
                raise RetriableAPIError(f"Invalid JSON: {body}")

    def request_decorator(self, func: Callable) -> Callable:
        """Instantiate a decorator for handling request failures (including 503, connection errors)."""
        decorator: Callable = backoff.on_exception(
            backoff.expo,
            (
                RetriableAPIError,
                RetriableInvalidCredentialsError,
                requests.exceptions.ReadTimeout,
                requests.exceptions.ConnectionError,
                ProtocolError,
                RemoteDisconnected,
                ChunkedEncodingError,
            ),
            max_tries=10,
            factor=4,
            on_backoff=self.backoff_handler,
        )(func)
        return decorator

    @property
    def timeout(self) -> int:
        """Return the request timeout limit in seconds."""
        return 500

    def backoff_handler(self, details) -> None:
        """Adds additional behaviour prior to retry."""
        logging.info(
            "Backing off {wait:0.1f} seconds after {tries} tries "
            "calling function {target} with args {args} and kwargs "
            "{kwargs}".format(**details)
        )

    def _fetch_parallelism(self) -> int:
        """Parallel workers for paginated API fetches (invoices, suppliers, etc.)."""
        return self.config.get("fetch_parallelism", 15)

    def _parallel_batch_size(self) -> int:
        """Target record count per parallel page batch before yielding."""
        return _DEFAULT_PARALLEL_BATCH_SIZE

    def _fetch_one_page(
        self, context: Optional[dict], page_token: Optional[Any]
    ) -> Tuple[Optional[Any], List[dict], Optional[Any]]:
        """Fetch one page using SDK path: prepare_request -> _request -> parse."""

        def do_fetch():
            prepared_request = self.prepare_request(
                context, next_page_token=page_token
            )
            resp = self._request(prepared_request, context)
            records = list(self.parse_response(resp))
            next_token = self.get_next_page_token(resp, page_token)
            return (resp, records, next_token)

        _response, records, next_token = self.request_decorator(do_fetch)()
        params = self.get_url_params(context, page_token)
        self.logger.info(
            "API call for offset=%s, limit=%s successful, records=%s",
            params.get("offset", ""),
            params.get("limit", ""),
            len(records),
        )
        return (page_token, records, next_token)

    def _fetch_one_page_with_params(
        self,
        page_token: Optional[Any],
        base_params: Dict[str, Any],
    ) -> Tuple[Optional[Any], List[dict], Optional[Any]]:
        """Fetch one page with explicit query params (no incremental replication filters)."""

        def do_fetch():
            params = dict(base_params)
            params["limit"] = self.config.get("limit", 50)
            params["offset"] = 0 if page_token is None else page_token
            prepared_request = self.build_prepared_request(
                method="GET",
                url=f"{self.url_base}{self.path}",
                params=params,
                headers=self.http_headers,
            )
            resp = self._request(prepared_request, None)
            records = list(self.parse_response(resp))
            next_token = self.get_next_page_token(resp, page_token)
            return (resp, records, next_token)

        _response, records, next_token = self.request_decorator(do_fetch)()
        self.logger.info(
            "API call for offset=%s, limit=%s successful, records=%s",
            0 if page_token is None else page_token,
            self.config.get("limit", 50),
            len(records),
        )
        return (page_token, records, next_token)

    def _iter_parallel_page_batches(
        self, base_params: Dict[str, Any]
    ) -> Iterator[List[dict]]:
        """Fetch paginated records in parallel batches using fixed query params."""
        max_workers = self._fetch_parallelism()
        limit = self.config.get("limit", 50)
        pages_per_batch = max(1, self._parallel_batch_size() // limit)
        batch_index = 0

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            while True:
                start_page = batch_index * pages_per_batch
                tokens = [
                    (None if p == 0 else p * limit)
                    for p in range(start_page, start_page + pages_per_batch)
                ]
                future_to_token = {
                    executor.submit(
                        self._fetch_one_page_with_params, t, base_params
                    ): t
                    for t in tokens
                }
                results = {}
                for future in as_completed(future_to_token):
                    token = future_to_token[future]
                    _page_token, records, next_token = future.result()
                    results[token] = (records, next_token)

                sorted_tokens = sorted(
                    results.keys(),
                    key=lambda t: (t is not None, t or 0),
                )
                done = False
                batch_records: List[dict] = []
                for token in sorted_tokens:
                    records, next_token = results[token]
                    batch_records.extend(records)
                    if next_token is None:
                        done = True

                offset_start = 0 if sorted_tokens[0] is None else sorted_tokens[0]
                offset_end = (
                    sorted_tokens[-1] if sorted_tokens[-1] is not None else 0
                )
                self.logger.info(
                    "Process batch: offset_start=%s, offset_end=%s, limit=%s, record_count=%s",
                    offset_start,
                    offset_end,
                    limit,
                    len(batch_records),
                )
                yield batch_records
                results.clear()
                if done:
                    break
                batch_index += 1

    def _iter_parallel_batches(self, context: Optional[dict]) -> Iterator[List[dict]]:
        """Fetch paginated records in parallel batches (same pattern as invoices)."""
        max_workers = self._fetch_parallelism()
        limit = self.config.get("limit", 50)
        pages_per_batch = max(1, self._parallel_batch_size() // limit)
        resume_from_offset = self.config.get("resume_from_offset")
        if resume_from_offset is not None and resume_from_offset > 0 and self.name == "invoices":
            page_index = resume_from_offset // limit
            batch_index = page_index // pages_per_batch
            self.logger.info(
                "Resuming from offset=%s (batch_index=%s, page_index=%s)",
                resume_from_offset,
                batch_index,
                page_index,
            )
        else:
            batch_index = 0
        start_date = (
            self.get_starting_timestamp(context) if self.replication_key else None
        )
        date_str = start_date.isoformat() if start_date is not None else "none"

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            while True:
                start_page = batch_index * pages_per_batch
                tokens = [
                    (None if p == 0 else p * limit)
                    for p in range(start_page, start_page + pages_per_batch)
                ]
                future_to_token = {
                    executor.submit(self._fetch_one_page, context, t): t
                    for t in tokens
                }
                results = {}
                for future in as_completed(future_to_token):
                    token = future_to_token[future]
                    _page_token, records, next_token = future.result()
                    results[token] = (records, next_token)

                sorted_tokens = sorted(
                    results.keys(),
                    key=lambda t: (t is not None, t or 0),
                )
                batch_record_count = 0
                done = False
                batch_records: List[dict] = []
                for token in sorted_tokens:
                    records, next_token = results[token]
                    batch_records.extend(records)
                    if next_token is None:
                        done = True

                offset_start = 0 if sorted_tokens[0] is None else sorted_tokens[0]
                offset_end = (
                    sorted_tokens[-1] if sorted_tokens[-1] is not None else 0
                )
                batch_record_count = len(batch_records)
                self.logger.info(
                    "Process batch: offset_start=%s, offset_end=%s, limit=%s, updated_at=%s, record_count=%s",
                    offset_start,
                    offset_end,
                    limit,
                    date_str,
                    batch_record_count,
                )
                self._parallel_batch_offset_start = offset_start
                self._parallel_batch_offset_end = offset_end
                yield batch_records
                results.clear()
                if done:
                    break
                batch_index += 1

    def get_records(self, context: Optional[dict]) -> Iterable[dict]:
        """Fetch records with parallel page requests (overrides SDK sequential sync)."""
        for batch_records in self._iter_parallel_batches(context):
            yield from batch_records
