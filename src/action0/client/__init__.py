"""
Backend-agnostic, fully typed HTTP API clients.

The library separates *what* is sent (requests, operations) from *how* it
is sent (the backend): the same client code runs synchronously, on asyncio
or on Twisted — only the backend changes, and the static types follow it.

- Ring 0 — raw HTTP: :py:class:`Client` sends
  :py:class:`action0.req.Request` instances through a backend
  (:py:data:`SyncBackend` / :py:data:`AsyncBackend` /
  :py:data:`DeferredBackend`).
- Ring 1 — typed APIs: :py:class:`Operation` /
  :py:class:`JsonOperation` describe endpoints as dataclasses,
  :py:class:`APIClient` sends them and returns parsed, typed results.

The built-in backends live in :py:mod:`action0.client.backends` (each
behind an optional dependency), the test doubles in
:py:mod:`action0.client.testing`.
"""

from .api import APIClient
from .auth import Auth
from .auth import AuthAsyncBackend
from .auth import AuthDeferredBackend
from .auth import AuthSyncBackend
from .auth import JWTSigner
from .auth import OAuth2ClientCredentials
from .auth import Signer
from .auth import Token
from .auth import TokenAuth
from .auth import TokenError
from .auth import jwt_encode
from .backend import AsyncBackend
from .backend import Backend
from .backend import BackendT_co
from .backend import BaseAsyncBackend
from .backend import BaseDeferredBackend
from .backend import BaseSyncBackend
from .backend import DeferredBackend
from .backend import FuturesBackend
from .backend import SendResultT_co
from .backend import SyncBackend
from .caching import AsyncCacheStore
from .caching import CachePolicy
from .caching import CacheStore
from .caching import CachingAsyncBackend
from .caching import CachingDeferredBackend
from .caching import CachingSyncBackend
from .caching import MemoryCache
from .client import Client
from .errors import APIError
from .errors import ClientError
from .errors import PayloadError
from .errors import TimeoutError
from .errors import TransportError
from .fields import FieldSpec
from .fields import Location
from .fields import body
from .fields import form_field
from .fields import header
from .fields import json_body
from .fields import json_field
from .fields import multipart_field
from .fields import path_param
from .fields import query
from .flow import AsyncRunner
from .flow import DeferredRunner
from .flow import FutureRunner
from .flow import Steps
from .flow import SyncRunner
from .flow import follow
from .hooks import Hook
from .hooks import LoggingHook
from .operation import JsonOperation
from .operation import Operation
from .operation import reserved_field_names
from .options import BodyMode
from .options import RequestOptions
from .options import Timeout
from .retry import RetryingAsyncBackend
from .retry import RetryingDeferredBackend
from .retry import RetryingSyncBackend
from .retry import RetryPolicy
from .wrapper import AsyncBackendWrapper
from .wrapper import DeferredBackendWrapper
from .wrapper import SyncBackendWrapper

__version__: str = "0.2.0"

__all__ = [
    "APIClient",
    "APIError",
    "AsyncBackend",
    "AsyncBackendWrapper",
    "AsyncCacheStore",
    "AsyncRunner",
    "Auth",
    "AuthAsyncBackend",
    "AuthDeferredBackend",
    "AuthSyncBackend",
    "Backend",
    "BackendT_co",
    "BaseAsyncBackend",
    "BaseDeferredBackend",
    "BaseSyncBackend",
    "BodyMode",
    "CachePolicy",
    "CacheStore",
    "CachingAsyncBackend",
    "CachingDeferredBackend",
    "CachingSyncBackend",
    "Client",
    "ClientError",
    "DeferredBackend",
    "DeferredBackendWrapper",
    "DeferredRunner",
    "FieldSpec",
    "FutureRunner",
    "FuturesBackend",
    "Hook",
    "JWTSigner",
    "JsonOperation",
    "Location",
    "LoggingHook",
    "MemoryCache",
    "OAuth2ClientCredentials",
    "Operation",
    "PayloadError",
    "RequestOptions",
    "RetryPolicy",
    "RetryingAsyncBackend",
    "RetryingDeferredBackend",
    "RetryingSyncBackend",
    "SendResultT_co",
    "Signer",
    "Steps",
    "SyncBackend",
    "SyncBackendWrapper",
    "SyncRunner",
    "Timeout",
    "TimeoutError",
    "Token",
    "TokenAuth",
    "TokenError",
    "TransportError",
    "body",
    "follow",
    "form_field",
    "header",
    "json_body",
    "json_field",
    "jwt_encode",
    "multipart_field",
    "path_param",
    "query",
    "reserved_field_names",
]
