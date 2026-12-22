"""Taegis Magic application logging."""

import functools
import logging
from collections.abc import Callable

from aiohttp import ClientHandlerType, ClientRequest, ClientResponse
from taegis_sdk_python.middlewares.utils import scrub_dict

TRACE_LOG_LEVEL = 5
logging.addLevelName(TRACE_LOG_LEVEL, "TRACE")


def trace(self: logging.Logger, message: str, *args, **kwargs):
    """
    Trace log level for function decorator.

    Parameters
    ----------
    self : logging.Logger
        Logger
    message : str
        Message to log
    """
    if self.isEnabledFor(TRACE_LOG_LEVEL):
        self._log(TRACE_LOG_LEVEL, message, args, **kwargs)


logging.Logger.trace = trace  # ty: ignore[missing-attribute]


def get_module_logger() -> logging.Logger:
    """
    Get the module logger object.

    Returns
    -------
    logging.Logger
        Taegis Magic module logger
    """
    logger = logging.getLogger("taegis_magic")
    logger.propagate = False
    if not logger.handlers:
        handler = logging.StreamHandler()
        formatter = logging.Formatter(
            "%(asctime)s::%(levelname)s::%(name)s::%(message)s"
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger


def get_sdk_logger() -> logging.Logger:
    """
    Get the taegis_sdk_python logger

    Returns
    -------
    logging.Logger
        taegis_sdk_python module logger
    """

    return logging.getLogger("taegis_sdk_python")


def tracing(func: Callable):
    """
    Log entry and exit from function.

    Parameters
    ----------
    func : Callable
        Function to log
    """

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        log = logging.getLogger(func.__module__)
        log.trace(f"Entering {func.__name__}(args: {args}, kwargs: {kwargs})...")  # ty: ignore[missing-attribute]

        try:
            result = func(*args, **kwargs)
        except Exception as exc:
            log.error(f"Exception raised in {func.__name__}. exception: {exc!s}")  # ty: ignore[missing-attribute]
            raise

        log.trace(f"Exiting {func.__name__}...")  # ty: ignore[missing-attribute]

        return result

    return wrapper


async def magics_headers_logging_middleware(
    req: ClientRequest, handler: ClientHandlerType
) -> ClientResponse:
    """Debug Log AIOHTTP Request and Response Headers.  Remove access tokens from headers and values.

    Parameters
    ----------
    req : ClientRequest
    handler : ClientHandlerType

    Returns
    -------
    ClientResponse
    """
    log = get_module_logger()

    headers = scrub_dict(req.headers)
    log.info(f"Request Headers: {headers}")
    resp = await handler(req)
    headers = scrub_dict(resp.headers)
    log.info(f"Response Headers: {headers}")
    return resp
