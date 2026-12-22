"""
CouchDB connection utilities.

This module provides:
- CouchDBClientFactory: Stateless factory for creating CloudantV1 clients
- CouchDBHandler: Base class for database operations

Design principles:
- No global shared clients (each backend gets its own client)
- No singleton pattern (stateless factory)
- No config file reading (config resolution happens in WatcherManager)
- Env var resolution happens at client creation time
- Clear errors on misconfiguration (no silent defaults)
"""

import logging
import os
import threading
from typing import Any

import requests
from ibm_cloud_sdk_core.api_exception import ApiException
from ibmcloudant import CouchDbSessionAuthenticator, cloudant_v1

from yggdrasil.couchdb.models import ChangesBatch, ChangesRow
from yggdrasil.errors import ExternalSystemUnavailableError
from yggdrasil.logging_utils import custom_logger

logger = custom_logger(__name__)


# Default cap on how large view pages grow when rows are dropped; matches the
# data-access default max_limit.
_DEFAULT_MAX_VIEW_PAGE_SIZE = 200


class _ViewNotFoundError(Exception):
    """Internal: the requested design document or view does not exist."""

    def __init__(self, api_exception: ApiException) -> None:
        super().__init__(str(api_exception))
        self.api_exception = api_exception


class CouchDBClientFactory:
    """
    Stateless factory for creating CouchDB/CloudantV1 clients.

    This factory:
    - Creates a NEW client on each call (no caching)
    - Validates URL has correct scheme
    - Resolves credentials from environment variables
    - Optionally verifies connection via ping

    Each backend instance should create its own client.
    No shared state, no locks, no singleton.
    """

    _logged_connections: set[tuple[str, str]] = set()
    _logged_lock = threading.Lock()

    @staticmethod
    def create_client(
        url: str,
        user_env: str,
        pass_env: str,
        *,
        verify_connection: bool = True,
        enable_retries: bool = True,
    ) -> cloudant_v1.CloudantV1:
        """
        Create a new CloudantV1 client.

        Args:
            url: CouchDB server URL (must include http:// or https://)
            user_env: Environment variable name containing username
            pass_env: Environment variable name containing password
            verify_connection: If True, ping server to fail fast (default True)
            enable_retries: If True (default), the SDK retries transient
                failures inside a single call (up to 3 extra attempts,
                including for PUT). Pass False where the caller owns a bounded
                retry policy of its own: an invisible transport retry would
                multiply that bound and repeat a write the caller meant to
                attempt exactly once.

        Returns:
            CloudantV1 client instance (caller owns this client)

        Raises:
            ValueError: If URL is missing scheme (http/https)
            RuntimeError: If required env var is missing
            ExternalSystemUnavailableError: If connection verification fails
        """
        # Validate URL has scheme
        if not url.startswith(("http://", "https://")):
            raise ValueError(
                f"CouchDB URL must include scheme (http:// or https://). "
                f"Got: {url!r}"
            )

        # Resolve credentials from env vars
        user = os.environ.get(user_env)
        if not user:
            raise RuntimeError(
                f"Missing required env var '{user_env}' for CouchDB username"
            )

        password = os.environ.get(pass_env)
        if not password:
            raise RuntimeError(
                f"Missing required env var '{pass_env}' for CouchDB password"
            )

        # Create client
        try:
            client = cloudant_v1.CloudantV1(
                authenticator=CouchDbSessionAuthenticator(user, password)
            )
            client.set_service_url(url)
            if enable_retries:
                client.enable_retries(max_retries=3, retry_interval=5.0)

            # Verify connection (fail fast)
            if verify_connection:
                info = client.get_server_information().get_result() or {}
                if isinstance(info, dict):
                    version = str(info.get("version", "unknown"))
                else:
                    version = "unknown"

                conn_key = (url, user)

                with CouchDBClientFactory._logged_lock:
                    if conn_key not in CouchDBClientFactory._logged_connections:
                        logger.info(
                            "Connected to CouchDB at %s (user=%s, version=%s)",
                            url,
                            user,
                            version,
                        )
                        CouchDBClientFactory._logged_connections.add(conn_key)
                    else:
                        logger.debug(
                            "Reconnected to CouchDB at %s (user=%s)",
                            url,
                            user,
                        )

            return client

        except Exception as e:
            # The CLI owns the operator-facing ERROR log for expected startup
            # failures. Keep the boundary detail available in development mode
            # without reporting the same failure twice in production.
            logger.debug("Failed to connect to CouchDB at %s: %s", url, e)
            raise ExternalSystemUnavailableError(
                "CouchDB",
                url,
                hint=(
                    "Check network/VPN connectivity and the "
                    "'external_systems.endpoints.couchdb' endpoint in the "
                    "Yggdrasil config."
                ),
            ) from e


class CouchDBHandler:
    """
    Base class for CouchDB operations on a specific database.

    Each handler instance owns its own CloudantV1 client created via
    CouchDBClientFactory. No shared clients, no connection pooling.

    Usage:
        handler = CouchDBHandler(
            db_name="projects",
            url="https://couch.example.org:5984",
            user_env="COUCH_USER",
            pass_env="COUCH_PASS",
        )
        doc = handler.fetch_document_by_id("doc123")
    """

    def __init__(
        self,
        db_name: str,
        *,
        url: str,
        user_env: str,
        pass_env: str,
        logger: logging.Logger | None = None,
        enable_retries: bool = True,
    ) -> None:
        """
        Initialize CouchDB handler for a specific database.

        Args:
            db_name: Database name to operate on
            url: CouchDB server URL (must include http:// or https://)
            user_env: Environment variable name containing username
            pass_env: Environment variable name containing password
            enable_retries: Whether the SDK may retry transient failures
                inside one call; see CouchDBClientFactory.create_client

        Raises:
            ValueError: If URL is missing scheme
            RuntimeError: If required env var is missing
            ExternalSystemUnavailableError: If database doesn't exist or
                connection fails
        """
        self._logger = logger or custom_logger(f"{__name__}.{type(self).__name__}")
        self.db_name = db_name

        # Create client via factory (each handler owns its client)
        self.server = CouchDBClientFactory.create_client(
            url=url,
            user_env=user_env,
            pass_env=pass_env,
            enable_retries=enable_retries,
        )

        # Store URL and credentials for raw HTTP requests (validated by factory above)
        self._url: str = url.rstrip("/")
        self._auth: tuple[str, str] = (
            os.environ[user_env],
            os.environ[pass_env],
        )

        # Verify database exists (fail fast)
        try:
            self.server.get_database_information(db=db_name)
        except ApiException as e:
            if e.status_code == 404:
                raise ExternalSystemUnavailableError(
                    "CouchDB",
                    url,
                    hint=f"Database '{db_name}' does not exist on the server.",
                ) from e
            raise

    def fetch_document_by_id(self, doc_id: str) -> dict[str, Any] | None:
        """
        Fetch a document from the database by its ID.

        Args:
            doc_id: The ID of the document to fetch.

        Returns:
            The retrieved document, or None if not found.
        """
        try:
            document = self.server.get_document(
                db=self.db_name, doc_id=doc_id
            ).get_result()
            if isinstance(document, dict):
                return document
            self._logger.warning(
                "Unexpected non-dict response when fetching %s", doc_id
            )
            return None
        except ApiException as e:
            if e.status_code == 404:
                self._logger.debug(
                    "Document '%s' not found in database '%s'",
                    doc_id,
                    self.db_name,
                )
                return None
            self._logger.error(
                "Cloudant API error fetching '%s' from %s: %s %s",
                doc_id,
                self.db_name,
                e.status_code,
                e.message,
            )
            raise
        except Exception as e:
            self._logger.error("Error while accessing database %s: %s", self.db_name, e)
            raise

    def put_document(
        self,
        doc_id: str,
        doc: dict[str, Any],
        *,
        rev: str | None = None,
    ) -> dict[str, Any]:
        """Write a document to the database by ID.

        Args:
            doc_id: Target document ID.
            doc: Document body. Must NOT contain '_id' or '_rev' — this method
                injects them. Caller contract: CouchDBExecutionClient.save() already
                validates this at the realm-facing boundary; this check is a
                defensive duplicate for any direct handler callers.
            rev: Current document revision. Required for updates; absent for create.

        Returns:
            Response dict from CouchDB: {"id": ..., "rev": ..., "ok": True}.

        Raises:
            ValueError: doc contains '_id' or '_rev'.
            ApiException: Propagated as-is. Callers distinguish:
                409 Conflict — document exists (on create) or rev mismatch (on update).
                404 Not Found — document absent (on update attempt).
        """
        reserved = {"_id", "_rev"} & doc.keys()
        if reserved:
            raise ValueError(
                f"doc must not contain {sorted(reserved)!r}. "
                "put_document() injects _id and _rev internally."
            )
        body = dict(doc)
        body["_id"] = doc_id
        if rev is not None:
            body["_rev"] = rev

        response = self.server.put_document(
            db=self.db_name,
            doc_id=doc_id,
            document=cloudant_v1.Document.from_dict(body),
        )
        return response.get_result()

    def find_documents(
        self,
        selector: dict[str, Any] | None = None,
        *,
        fields: list[str] | None = None,
        limit: int = 200,
        view: tuple[str, str] | None = None,
        view_key: Any = None,
        max_page_size: int = _DEFAULT_MAX_VIEW_PAGE_SIZE,
    ) -> list[dict[str, Any]]:
        """
        Find documents in this database, via a view if available, else Mango.

        At least one of ``selector`` and ``view`` must be given:

        - selector only: Mango ``post_find()`` query.
        - view only: view query; a missing view raises the 404 ApiException.
        - both: view query; only if the view (or its design document) does not
          exist (HTTP 404) does it fall back to Mango with ``selector``.

        An existing view's result is returned as is, even if empty. The view
        path does NOT evaluate ``selector``; when passing both, make sure
        ``view`` + ``view_key`` select the same documents as ``selector``.

        Args:
            selector: Optional Mango query selector dict
                      (e.g. {"status": {"$eq": "ready"}}). Used directly, or as
                      the fallback when the view is missing.
            fields: Optional list of field names to include in results.
                    If None or empty, all fields are returned. Applied
                    client-side on the view path.
            limit: Maximum number of documents to return (default: 200)
            view: Optional ``(ddoc, view_name)`` tuple; ddoc without the
                  ``_design/`` prefix.
            view_key: Optional key to filter view rows. When None, all view
                      rows are returned (up to ``limit``).
            max_page_size: Upper bound on the view page size when pages grow
                      after dropped rows (see _find_documents_via_view). Never
                      below ``limit``. Ignored for Mango queries.

        Returns:
            List of matching documents. Empty list if no matches.

        Raises:
            ValueError: Neither ``selector`` nor ``view`` given.
            ApiException: Backend failure, including a missing view when no
                ``selector`` was given to fall back to.
        """
        if view is None:
            if selector is None:
                raise ValueError(
                    "find_documents() requires a selector, a view, or both."
                )
            return self._find_documents_mango(selector, fields=fields, limit=limit)
        try:
            # View exists -> its result is authoritative, even if empty.
            return self._find_documents_via_view(
                view,
                key=view_key,
                fields=fields,
                limit=limit,
                max_page_size=max_page_size,
            )
        except _ViewNotFoundError as e:
            ddoc, view_name = view
            if selector is None:
                self._logger.error(
                    "View '%s/%s' not found on '%s' and no selector to fall back to",
                    ddoc,
                    view_name,
                    self.db_name,
                )
                raise e.api_exception from None
            # Only a missing view falls back to Mango.
            self._logger.warning(
                "View '%s/%s' not found on '%s'; falling back to Mango query",
                ddoc,
                view_name,
                self.db_name,
            )
            return self._find_documents_mango(selector, fields=fields, limit=limit)

    def _find_documents_via_view(
        self,
        view: tuple[str, str],
        *,
        key: Any,
        fields: list[str] | None,
        limit: int,
        max_page_size: int,
    ) -> list[dict[str, Any]]:
        """Query a view for documents.

        Returns an empty list when the view exists but no rows match.

        CouchDB applies ``limit`` to view *rows*, but rows can be dropped here:
        rows whose included doc is null (e.g. a linked ``{"_id": ...}`` value
        pointing at a missing doc) and repeat emits of the same doc. So a page
        of ``limit`` rows can yield fewer than ``limit`` docs even though more
        matches exist. When that happens, the next page is fetched with
        ``skip`` until ``limit`` docs are collected or the rows run out.

        The first page is ``limit`` rows, so the common case (no dropped rows)
        is a single request reading no extra docs. Each follow-up page doubles
        in size, capped at ``max(limit, max_page_size)``, so a long run of
        dropped rows costs a logarithmic number of requests rather than one
        per row.

        Raises:
            _ViewNotFoundError: The view or its design document does not exist
                (HTTP 404); carries the original ApiException.
            ApiException: Any other backend failure, propagated as-is.
        """
        ddoc, view_name = view
        docs: list[dict[str, Any]] = []
        seen_ids: set[str] = set()
        skip = 0
        page_size = limit
        page_cap = max(limit, max_page_size)
        while len(docs) < limit:
            try:
                result = self.query_view(
                    ddoc,
                    view_name,
                    key=key,
                    limit=page_size,
                    skip=skip,
                    include_docs=True,
                )
            except ApiException as e:
                if e.status_code == 404:
                    raise _ViewNotFoundError(e) from e
                raise

            rows = result.get("rows") or []
            for row in rows:
                doc = row.get("doc") if isinstance(row, dict) else None
                if not isinstance(doc, dict):
                    continue  # linked doc missing/deleted
                doc_id = doc.get("_id")
                # A view may emit the same doc multiple times; return it once.
                if doc_id is not None:
                    if doc_id in seen_ids:
                        continue
                    seen_ids.add(doc_id)
                if fields:
                    doc = {f: doc[f] for f in fields if f in doc}
                docs.append(doc)

            if len(rows) < page_size:
                break  # last page: no more rows in the view
            skip += len(rows)
            # Rows were dropped; read further ahead on the next page.
            page_size = min(page_size * 2, page_cap)
        return docs[:limit]

    def _find_documents_mango(
        self,
        selector: dict[str, Any],
        *,
        fields: list[str] | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        """Run a Mango selector query via the cloudant SDK post_find() endpoint."""
        try:
            response = self.server.post_find(
                db=self.db_name,
                selector=selector,
                fields=fields or [],
                limit=limit,
            )
            result = response.get_result()
            if not isinstance(result, dict):
                self._logger.warning(
                    "Unexpected non-dict response from post_find on '%s'", self.db_name
                )
                return []
            warning = result.get("warning")
            if warning:
                self._logger.warning(
                    "CouchDB Mango query on '%s' may be doing a full collection scan "
                    "(no matching index): %s",
                    self.db_name,
                    warning,
                )
            docs = result.get("docs", [])
            return docs if isinstance(docs, list) else []
        except ApiException as e:
            self._logger.error(
                "Cloudant API error in find_documents on '%s': %s %s",
                self.db_name,
                e.status_code,
                e.message,
            )
            raise
        except Exception as e:
            self._logger.error(
                "Error in find_documents on database '%s': %s", self.db_name, e
            )
            raise

    def post_document(self, doc: dict[str, Any]) -> dict[str, Any]:
        """Create a document and let CouchDB generate the document ID.

        Unlike put_document(), the caller does not supply a doc_id. CouchDB
        assigns a UUID. Use this when the logical identity of the document
        will be determined by a selector or view query rather than a known ID.

        Args:
            doc: Document body. Must NOT contain '_id' or '_rev'.

        Returns:
            Response dict from CouchDB: {"id": <generated>, "rev": ..., "ok": True}.

        Raises:
            ValueError: doc contains '_id' or '_rev'.
            ApiException: Propagated as-is on backend failure.
        """
        reserved = {"_id", "_rev"} & doc.keys()
        if reserved:
            raise ValueError(
                f"doc must not contain {sorted(reserved)!r}. "
                "post_document() does not accept pre-assigned identity fields."
            )
        body = dict(doc)
        try:
            response = self.server.post_document(
                db=self.db_name,
                document=cloudant_v1.Document.from_dict(body),
            )
            return response.get_result()
        except ApiException as e:
            self._logger.error(
                "Cloudant API error in post_document on '%s': %s %s",
                self.db_name,
                e.status_code,
                e.message,
            )
            raise
        except Exception as e:
            self._logger.error(
                "Error in post_document on database '%s': %s", self.db_name, e
            )
            raise

    def query_view(
        self,
        ddoc: str,
        view: str,
        *,
        key: Any = None,
        limit: int | None = None,
        skip: int | None = None,
        include_docs: bool = False,
        reduce: bool = False,
        stable: bool = False,
    ) -> dict[str, Any]:
        """Query a CouchDB view and return the raw result dict.

        Callers access ``result["rows"]`` for the list of view rows.

        Args:
            ddoc: Design document name (without the ``_design/`` prefix).
            view: View name within the design document.
            key: Optional key to filter rows. When None, all rows are returned.
                 Omitted from the request entirely when None — do not pass None
                 to query for documents with a null key; that case is not
                 supported by this method.
            limit: Maximum number of rows to return. Omitted when None.
            skip: Number of rows to skip before returning results. Omitted
                  when None or 0.
            include_docs: If True, include full document bodies in each row.
                          Defaults to False. Set to True when the caller needs
                          ``_id`` and ``_rev`` without a separate fetch.
            reduce: If True, run the view's reduce function. Defaults to False.
                    Save-path callers must use False to get individual map rows
                    with ``id`` fields — a reduce result has no row ``id``.
            stable: If True, request a stable (potentially stale) view read.
                    Defaults to False, which uses CouchDB's default (update
                    before responding). Combining stable=True with update=True
                    (the CouchDB default) is generally discouraged per IBM SDK
                    docs — omit unless you have a specific reason.

        Returns:
            Raw result dict containing at least ``{"rows": [...]}``.

        Raises:
            ApiException: Propagated as-is on backend failure. A 404 (design
                document or view missing) is logged at debug level only.
        """
        kwargs: dict[str, Any] = {
            "db": self.db_name,
            "ddoc": ddoc,
            "view": view,
            "include_docs": include_docs,
            "reduce": reduce,
            "stable": stable,
        }
        if key is not None:
            kwargs["key"] = key
        if limit is not None:
            kwargs["limit"] = limit
        if skip:
            kwargs["skip"] = skip
        try:
            response = self.server.post_view(**kwargs)
            result = response.get_result()
            if not isinstance(result, dict):
                self._logger.warning(
                    "Unexpected non-dict response from post_view on '%s' ('%s/%s')",
                    self.db_name,
                    ddoc,
                    view,
                )
                return {"rows": []}
            return result
        except ApiException as e:
            # 404 = design doc or view missing; callers may handle it (e.g.
            # find_documents falls back to Mango), so don't log it as an error.
            log = self._logger.debug if e.status_code == 404 else self._logger.error
            log(
                "Cloudant API error in query_view on '%s' ('%s/%s'): %s %s",
                self.db_name,
                ddoc,
                view,
                e.status_code,
                e.message,
            )
            raise
        except Exception as e:
            self._logger.error(
                "Error in query_view on '%s' ('%s/%s'): %s",
                self.db_name,
                ddoc,
                view,
                e,
            )
            raise

    def fetch_changes_raw(
        self,
        *,
        since: str | int | None = None,
        feed: str = "normal",
        limit: int | None = None,
        timeout_ms: int = 30_000,
    ) -> ChangesBatch:
        """Fetch one ``_changes`` batch via a raw HTTP GET request.

        Uses ``requests`` directly (not the IBM SDK) so that exception types are
        predictable and classifiable by :func:`is_transient_poll_error`.

        Args:
            since:      Resume token.  ``None`` is sent as ``"0"`` (from the start).
            feed:       CouchDB feed mode — ``"normal"`` or ``"longpoll"``.
            limit:      Maximum rows to return.  ``None`` omits the parameter.
            timeout_ms: CouchDB-internal timeout for longpoll.  A socket-level timeout
                        of ``timeout_ms / 1000 + 5`` is applied to the HTTP request,
                        giving CouchDB time to respond before the socket closes.

        Returns:
            Parsed :class:`ChangesBatch`.

        Raises:
            requests.exceptions.Timeout:         Socket/read timeout.
            requests.exceptions.ConnectionError: Network-level failure.
            requests.exceptions.HTTPError:       Non-2xx HTTP response (after
                                                 ``raise_for_status()``).
            ValueError / KeyError:               Malformed JSON response.
        """
        url = f"{self._url}/{self.db_name}/_changes"
        params: dict[str, Any] = {
            "feed": feed,
            "since": since if since is not None else "0",
            "include_docs": "false",
        }
        if limit is not None:
            params["limit"] = limit
        if feed == "longpoll":
            # Pass CouchDB's own timeout so it returns before the socket closes
            params["timeout"] = timeout_ms

        socket_timeout = timeout_ms / 1000 + 5  # 5 s margin beyond CouchDB timeout
        response = requests.get(
            url,
            params=params,
            auth=self._auth,
            timeout=socket_timeout,
        )
        response.raise_for_status()

        data: dict[str, Any] = response.json()
        rows: list[ChangesRow] = []
        for r in data.get("results", []):
            changes_list = r.get("changes")
            rev = changes_list[0]["rev"] if changes_list else None
            rows.append(
                ChangesRow(
                    id=r["id"],
                    seq=r["seq"],
                    deleted=r.get("deleted", False),
                    rev=rev,
                )
            )
        return ChangesBatch(
            rows=rows,
            last_seq=data.get("last_seq"),
            pending=int(data.get("pending", 0)),
        )


def is_transient_poll_error(exc: Exception) -> bool:
    """Return True for transient ``_changes`` polling failures (requests-based).

    Used **only** for errors raised by :meth:`CouchDBHandler.fetch_changes_raw`,
    which uses the ``requests`` library directly.

    Classification:
    - ``requests.Timeout`` / ``ConnectionError`` → transient (network)
    - HTTP 5xx → transient (server-side)
    - HTTP 4xx (other), parse errors → permanent
    """
    if isinstance(
        exc, requests.exceptions.Timeout | requests.exceptions.ConnectionError
    ):
        return True
    if isinstance(exc, requests.exceptions.HTTPError):
        status = exc.response.status_code if exc.response is not None else None
        return status is not None and status >= 500
    return False


def is_transient_doc_fetch_error(exc: Exception) -> bool:
    """Return True for transient document fetch failures (IBM SDK-based).

    Used **only** for errors raised by :meth:`CouchDBHandler.fetch_document_by_id`,
    which uses the IBM CloudantV1 SDK.

    Note: 404 is *not* raised by ``fetch_document_by_id`` — it returns ``None`` instead.
    So this function will never be called for a 404.

    Classification:
    - ``ApiException`` with 5xx or 429 → transient
    - ``ApiException`` with 4xx other → permanent
    - ``requests.Timeout`` / ``ConnectionError`` → transient (defensive; SDK may surface these)
    - Other exceptions → permanent
    """
    # Duck-type check: any exception with an integer status_code is treated as
    # an API-style error (covers real ApiException and test mocks alike).
    status = getattr(exc, "status_code", None)
    if isinstance(status, int):
        return status >= 500 or status == 429
    # Defensive: IBM SDK may surface network failures as requests exceptions in some versions
    if isinstance(
        exc, requests.exceptions.Timeout | requests.exceptions.ConnectionError
    ):
        return True
    return False
