"""Home Assistant integration setup for hass_databricks."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import timedelta
import logging
import time
from typing import Any, Callable

import aiohttp

from homeassistant.config_entries import ConfigEntry, SOURCE_REAUTH
from homeassistant.core import HomeAssistant, ServiceCall
from homeassistant.exceptions import ConfigEntryNotReady, HomeAssistantError
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.util import dt as dt_util
from homeassistant.helpers.event import (
    async_track_time_change,
    async_track_time_interval,
)
from homeassistant.helpers.storage import Store
from homeassistant.const import Platform

from .schedule import SCHEDULE_INTERVAL, SCHEDULE_WEEKLY, WEEKDAYS, parse_times
from .const import (
    CONF_ACCESS_TOKEN,
    CONF_AUTO_SYNC_ENABLED,
    CONF_AUTO_SYNC_INTERVAL_MINUTES,
    CONF_AUTO_SYNC_MODE,
    CONF_AUTO_SYNC_TIMES,
    CONF_AUTO_SYNC_WEEKDAYS,
    CONF_CATALOG,
    CONF_CHUNK_SIZE,
    CONF_DB_PATH,
    CONF_DBX_VOLUMES_PATH,
    CONF_ENTITY_LIKE,
    CONF_HTTP_PATH,
    CONF_HOT_COPY_DB,
    CONF_KEEP_LOCAL_FILE,
    CONF_LOCAL_PATH,
    CONF_SCHEMA,
    CONF_SERVER_HOSTNAME,
    CONF_SYNC_METADATA,
    CONF_SYNC_STATISTICS,
    DEFAULT_STATS_LOOKBACK_HOURS,
    DEFAULT_SYNC_METADATA,
    DEFAULT_SYNC_STATISTICS,
    SYNC_META_LAST_STATS_TS,
    SYNC_META_METADATA_HASHES,
    CONF_TABLE,
    DEFAULT_AUTO_SYNC_ENABLED,
    DEFAULT_AUTO_SYNC_INTERVAL_MINUTES,
    DEFAULT_AUTO_SYNC_MODE,
    DEFAULT_AUTO_SYNC_TIMES,
    DEFAULT_AUTO_SYNC_WEEKDAYS,
    DEFAULT_CHUNK_SIZE,
    DEFAULT_DB_FILENAME,
    DEFAULT_ENTITY_LIKE,
    DEFAULT_INCREMENTAL_LOOKBACK_MINUTES,
    DEFAULT_LOCAL_PATH,
    DOMAIN,
    EVENT_SYNC_RESULT,
    SERVICE_SYNC,
    SYNC_META_AVAILABLE,
    SYNC_META_LAST_ERROR,
    SYNC_META_LAST_FILENAME,
    SYNC_META_LAST_ROWS,
    SYNC_META_LAST_RUN_TS,
    SYNC_META_LAST_SINCE_TS,
    SYNC_META_LAST_STATUS,
    SYNC_META_LAST_UNAVAILABLE_LOG,
    STORAGE_KEY_PREFIX,
    STORAGE_VERSION,
    SYNC_META_LAST_SUCCESS_TS,
    SYNC_META_LAST_TARGET,
    SYNC_META_LAST_TRIGGER,
)

_LOGGER = logging.getLogger(__name__)
PLATFORMS: list[Platform] = [Platform.SENSOR, Platform.BUTTON]


@dataclass
class HassDataBricksRuntimeData:
    """Runtime data for a hass_databricks config entry."""

    store: Any
    sync_meta: dict = field(default_factory=dict)
    sync_func: Callable | None = None
    unsub_auto_sync: Callable | None = None


async def async_test_databricks_connection(
    server_hostname: str,
    http_path: str,
    access_token: str,
    session: aiohttp.ClientSession | None = None,
    timeout_seconds: int = 30,
) -> dict[str, Any]:
    """Test connectivity to a Databricks SQL warehouse with SELECT 1.

    Retries with exponential backoff for up to ``timeout_seconds`` to allow
    the Databricks SQL warehouse to wake from an idle state.  Auth errors
    (401/403) are returned immediately without retry.
    """
    import asyncio as _asyncio

    close_session = False
    if session is None:
        session = aiohttp.ClientSession()
        close_session = True

    url = f"https://{server_hostname}/api/2.0/sql/statements"
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json",
    }
    warehouse_id = http_path.strip("/").split("/")[-1]
    payload = {
        "warehouse_id": warehouse_id,
        "statement": "SELECT 1",
        "wait_timeout": "10s",
    }

    delays = [2, 4, 8, 16]  # exponential back-off steps
    attempts = 1 + len(delays)  # first try + retries
    last_error: str = "cannot_connect"

    try:
        for attempt in range(attempts):
            try:
                async with session.post(url, headers=headers, json=payload) as resp:
                    if resp.status in (401, 403):
                        return {"success": False, "error": "invalid_auth"}
                    if resp.status >= 400:
                        _LOGGER.warning(
                            "Databricks connection test returned %s: %s",
                            resp.status,
                            (await resp.text())[:500],
                        )
                    resp.raise_for_status()
                    result = await resp.json()
                    state = result.get("status", {}).get("state", "")
                    if state in ("FAILED", "CANCELED"):
                        last_error = "cannot_connect"
                    else:
                        return {"success": True}
            except aiohttp.ClientResponseError as err:
                if err.status in (401, 403):
                    return {"success": False, "error": "invalid_auth"}
                last_error = "cannot_connect"
            except Exception:
                last_error = "cannot_connect"

            # Don't sleep after the last attempt
            if attempt < len(delays):
                await _asyncio.sleep(delays[attempt])

        return {"success": False, "error": last_error}
    finally:
        if close_session:
            await session.close()


def _extras_summary(metadata: dict | None, statistics: dict | None) -> str:
    """Counts (never values) of the statistics/metadata syncs for the Activity line."""
    parts = []
    if statistics is not None:
        if statistics.get("error"):
            parts.append("statistics failed")
        else:
            parts.append(f"{statistics.get('rows', 0):,} statistics")
    if metadata is not None:
        ok, bad = len(metadata.get("tables") or {}), len(metadata.get("errors") or {})
        if not ok and not bad and metadata.get("unchanged"):
            parts.append("metadata unchanged")
        else:
            parts.append(f"{ok} metadata tables" + (f", {bad} failed" if bad else ""))
    return "".join(f", {p}" for p in parts)


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up hass_databricks from a config entry."""
    # Test connection before completing setup
    session = async_get_clientsession(hass)
    conn_result = await async_test_databricks_connection(
        server_hostname=entry.data[CONF_SERVER_HOSTNAME],
        http_path=entry.data[CONF_HTTP_PATH],
        access_token=entry.data[CONF_ACCESS_TOKEN],
        session=session,
    )
    if not conn_result["success"]:
        if conn_result["error"] == "invalid_auth":
            await hass.config_entries.flow.async_init(
                DOMAIN,
                context={"source": SOURCE_REAUTH, "entry_id": entry.entry_id},
                data={
                    CONF_SERVER_HOSTNAME: entry.data[CONF_SERVER_HOSTNAME],
                    CONF_HTTP_PATH: entry.data[CONF_HTTP_PATH],
                },
            )
            return False
        ir.async_create_issue(
            hass,
            DOMAIN,
            f"sync_failed_{entry.entry_id}",
            is_fixable=False,
            severity=ir.IssueSeverity.ERROR,
            translation_key="sync_failed",
            translation_placeholders={
                "target": "connection test",
                "error": str(conn_result.get("error", "unknown")),
            },
        )
        raise ConfigEntryNotReady(
            f"Cannot connect to Databricks: {conn_result.get('error', 'unknown')}"
        )

    store = Store[dict](hass, STORAGE_VERSION, f"{STORAGE_KEY_PREFIX}.{entry.entry_id}")
    sync_meta = await store.async_load() or {}

    runtime_data = HassDataBricksRuntimeData(store=store, sync_meta=sync_meta)
    entry.runtime_data = runtime_data

    # Track loaded entries for service lifecycle
    hass.data.setdefault(DOMAIN, set())
    hass.data[DOMAIN].add(entry.entry_id)

    async def _record_sync_result(
        *,
        success: bool,
        trigger: str,
        target: str,
        since_ts: float | None = None,
        run_ts: float | None = None,
        last_success_ts: float | None = None,
        rows: int | None = None,
        filename: str | None = None,
        error: str | None = None,
        metadata: dict | None = None,
        statistics: dict | None = None,
    ) -> None:
        """Record one sync run for Activity/Logbook and automations."""
        sync_meta = entry.runtime_data.sync_meta

        # Log once when service becomes unavailable
        issue_id = f"sync_failed_{entry.entry_id}"
        if success:
            ir.async_delete_issue(hass, DOMAIN, issue_id)
        else:
            ir.async_create_issue(
                hass,
                DOMAIN,
                issue_id,
                is_fixable=False,
                severity=ir.IssueSeverity.ERROR,
                translation_key="sync_failed",
                translation_placeholders={
                    "target": target,
                    "error": error or "unknown",
                },
            )

        if not success:
            was_available = sync_meta.get(SYNC_META_AVAILABLE, True)
            if was_available:
                _LOGGER.warning(
                    "hass_databricks sync unavailable: %s", error or "unknown error"
                )
                sync_meta[SYNC_META_AVAILABLE] = False
                sync_meta[SYNC_META_LAST_UNAVAILABLE_LOG] = run_ts
        else:
            was_available = sync_meta.get(SYNC_META_AVAILABLE, True)
            if not was_available:
                _LOGGER.info("hass_databricks sync reconnected and operational")
                sync_meta[SYNC_META_AVAILABLE] = True

        extras = _extras_summary(metadata, statistics)
        if success:
            message = f"Sync succeeded ({rows} rows{extras}) -> {target}"
            if filename:
                message = f"{message} ({filename})"
        else:
            message = f"Sync failed -> {target}: {error or 'unknown error'}{extras}"

        await hass.services.async_call(
            "logbook",
            "log",
            {
                "name": "HASS Databricks",
                "message": message,
                "domain": DOMAIN,
            },
            blocking=False,
        )

        hass.bus.async_fire(
            EVENT_SYNC_RESULT,
            {
                "entry_id": entry.entry_id,
                "success": success,
                "trigger": trigger,
                "target": target,
                "since_ts": since_ts,
                "run_ts": run_ts,
                "last_success_ts": last_success_ts,
                "rows": rows,
                "filename": filename,
                "error": error,
                "metadata": metadata,
                "statistics": statistics,
            },
        )

    async def _run_sync(call_data: dict, trigger: str) -> None:
        """Run one sync execution for this config entry."""
        try:
            from .pipeline import SyncRequest, run_sync_pipeline
        except ImportError as err:
            raise HomeAssistantError(
                "Sync dependencies are unavailable in this Home Assistant runtime. "
                "Check integration requirements and container build dependencies."
            ) from err

        data = entry.data
        opts = entry.options

        db_path = call_data.get(CONF_DB_PATH) or hass.config.path(DEFAULT_DB_FILENAME)

        request = SyncRequest(
            db_path=db_path,
            server_hostname=data[CONF_SERVER_HOSTNAME],
            http_path=data[CONF_HTTP_PATH],
            access_token=data[CONF_ACCESS_TOKEN],
            catalog=call_data.get(CONF_CATALOG, data[CONF_CATALOG]),
            schema=call_data.get(CONF_SCHEMA, data[CONF_SCHEMA]),
            table=call_data.get(CONF_TABLE, data[CONF_TABLE]),
            local_path=call_data.get(
                CONF_LOCAL_PATH, opts.get(CONF_LOCAL_PATH, DEFAULT_LOCAL_PATH)
            ),
            dbx_volumes_path=call_data.get(
                CONF_DBX_VOLUMES_PATH, data[CONF_DBX_VOLUMES_PATH]
            ),
            entity_like=call_data.get(
                CONF_ENTITY_LIKE, opts.get(CONF_ENTITY_LIKE, DEFAULT_ENTITY_LIKE)
            ),
            chunk_size=int(
                call_data.get(
                    CONF_CHUNK_SIZE, opts.get(CONF_CHUNK_SIZE, DEFAULT_CHUNK_SIZE)
                )
            ),
            keep_local_file=bool(
                call_data.get(
                    CONF_KEEP_LOCAL_FILE, opts.get(CONF_KEEP_LOCAL_FILE, False)
                )
            ),
            hot_copy_db=call_data.get(CONF_HOT_COPY_DB),
            min_last_updated_ts=None,
            session=async_get_clientsession(hass),
            hass=hass,
        )

        last_success_ts = entry.runtime_data.sync_meta.get(SYNC_META_LAST_SUCCESS_TS)
        if last_success_ts is not None:
            lookback_seconds = DEFAULT_INCREMENTAL_LOOKBACK_MINUTES * 60
            request.min_last_updated_ts = float(last_success_ts) - lookback_seconds

        target = f"{request.catalog}.{request.schema}.{request.table}"
        run_ts = time.time()

        async def _start_reauth_if_needed(err: Exception) -> None:
            """Trigger reauthentication flow on auth-related failures."""
            err_text = str(err).lower()
            auth_markers = ("auth", "token", "unauthorized", "forbidden", "401")
            if not any(marker in err_text for marker in auth_markers):
                return
            await hass.config_entries.flow.async_init(
                DOMAIN,
                context={"source": SOURCE_REAUTH, "entry_id": entry.entry_id},
                data={
                    CONF_SERVER_HOSTNAME: data[CONF_SERVER_HOSTNAME],
                    CONF_HTTP_PATH: data[CONF_HTTP_PATH],
                },
            )

        # Metadata runs first and never raises, so it is independent of the
        # sensor sync (which raises when it extracts zero rows).
        metadata_result = None
        if opts.get(CONF_SYNC_METADATA, DEFAULT_SYNC_METADATA):
            try:
                from .metadata import run_metadata_sync

                sync_meta = entry.runtime_data.sync_meta
                metadata_result = await run_metadata_sync(
                    request, sync_meta.get(SYNC_META_METADATA_HASHES)
                )
                if metadata_result.get("hashes"):
                    sync_meta[SYNC_META_METADATA_HASHES] = {
                        **(sync_meta.get(SYNC_META_METADATA_HASHES) or {}),
                        **metadata_result["hashes"],
                    }
                    await store.async_save(sync_meta)
                for table, table_err in metadata_result["errors"].items():
                    _LOGGER.warning("Metadata sync of %s failed: %s", table, table_err)
            except Exception as err:  # pylint: disable=broad-except
                _LOGGER.warning("Metadata sync failed: %s", err)
                metadata_result = {"tables": {}, "errors": {"all": str(err)}}

        # Long-term statistics: incremental, isolated like metadata.
        statistics_result = None
        if opts.get(CONF_SYNC_STATISTICS, DEFAULT_SYNC_STATISTICS):
            try:
                from .long_term_stats import run_statistics_sync

                sync_meta = entry.runtime_data.sync_meta
                last_stats_ts = sync_meta.get(SYNC_META_LAST_STATS_TS)
                since = (
                    None
                    if last_stats_ts is None
                    else float(last_stats_ts) - DEFAULT_STATS_LOOKBACK_HOURS * 3600
                )
                statistics_result = await run_statistics_sync(request, since)
                if statistics_result["max_start_ts"] is not None:
                    sync_meta[SYNC_META_LAST_STATS_TS] = max(
                        float(last_stats_ts or 0), statistics_result["max_start_ts"]
                    )
                    await store.async_save(sync_meta)
            except Exception as err:  # pylint: disable=broad-except
                _LOGGER.warning("Statistics sync failed: %s", err)
                statistics_result = {"rows": 0, "error": str(err)}

        _LOGGER.info("Starting hass_databricks sync service")
        try:
            result = await run_sync_pipeline(request)
        except Exception as err:
            try:
                await _start_reauth_if_needed(err)
            except Exception:
                _LOGGER.debug("Failed to start reauthentication flow", exc_info=True)
            sync_meta = entry.runtime_data.sync_meta
            sync_meta[SYNC_META_LAST_RUN_TS] = run_ts
            sync_meta[SYNC_META_LAST_STATUS] = "failed"
            sync_meta[SYNC_META_LAST_TRIGGER] = trigger
            sync_meta[SYNC_META_LAST_TARGET] = target
            sync_meta[SYNC_META_LAST_SINCE_TS] = request.min_last_updated_ts
            sync_meta[SYNC_META_LAST_ROWS] = None
            sync_meta[SYNC_META_LAST_FILENAME] = None
            sync_meta[SYNC_META_LAST_ERROR] = str(err)
            await store.async_save(sync_meta)
            await _record_sync_result(
                success=False,
                trigger=trigger,
                target=target,
                since_ts=request.min_last_updated_ts,
                run_ts=run_ts,
                last_success_ts=sync_meta.get(SYNC_META_LAST_SUCCESS_TS),
                error=str(err),
                metadata=metadata_result,
                statistics=statistics_result,
            )
            raise

        _LOGGER.info(
            "Completed hass_databricks sync: file=%s rows=%s",
            result["filename"],
            result["rows"],
        )
        sync_meta = entry.runtime_data.sync_meta
        new_last_success_ts = float(result.get("max_last_updated_ts") or time.time())
        sync_meta[SYNC_META_LAST_RUN_TS] = run_ts
        sync_meta[SYNC_META_LAST_STATUS] = "success"
        sync_meta[SYNC_META_LAST_TRIGGER] = trigger
        sync_meta[SYNC_META_LAST_TARGET] = target
        sync_meta[SYNC_META_LAST_SINCE_TS] = request.min_last_updated_ts
        sync_meta[SYNC_META_LAST_ROWS] = int(result["rows"])
        sync_meta[SYNC_META_LAST_FILENAME] = str(result["filename"])
        sync_meta[SYNC_META_LAST_ERROR] = None
        sync_meta[SYNC_META_LAST_SUCCESS_TS] = new_last_success_ts
        await store.async_save(sync_meta)

        await _record_sync_result(
            success=True,
            trigger=trigger,
            target=target,
            since_ts=request.min_last_updated_ts,
            run_ts=run_ts,
            last_success_ts=new_last_success_ts,
            rows=int(result["rows"]),
            filename=str(result["filename"]),
            metadata=metadata_result,
            statistics=statistics_result,
        )

    entry.runtime_data.sync_func = _run_sync

    async def handle_sync(call: ServiceCall) -> None:
        await _run_sync(call.data, "service")

    auto_sync_enabled = bool(
        entry.options.get(CONF_AUTO_SYNC_ENABLED, DEFAULT_AUTO_SYNC_ENABLED)
    )
    auto_sync_interval_minutes = int(
        entry.options.get(
            CONF_AUTO_SYNC_INTERVAL_MINUTES, DEFAULT_AUTO_SYNC_INTERVAL_MINUTES
        )
    )
    if auto_sync_enabled:

        async def _handle_scheduled_sync(_now) -> None:
            try:
                await _run_sync({}, "scheduled")
            except HomeAssistantError:
                _LOGGER.exception("Scheduled hass_databricks sync failed")
            except Exception:
                _LOGGER.exception("Unexpected scheduled hass_databricks sync failure")

        mode = entry.options.get(CONF_AUTO_SYNC_MODE, DEFAULT_AUTO_SYNC_MODE)
        if mode == SCHEDULE_INTERVAL:
            interval = timedelta(minutes=max(1, auto_sync_interval_minutes))
            entry.runtime_data.unsub_auto_sync = async_track_time_interval(
                hass, _handle_scheduled_sync, interval
            )
            _LOGGER.debug(
                "Automatic sync enabled for %s every %s minutes",
                entry.entry_id,
                auto_sync_interval_minutes,
            )
        else:
            try:
                times = parse_times(
                    entry.options.get(CONF_AUTO_SYNC_TIMES, DEFAULT_AUTO_SYNC_TIMES)
                )
            except ValueError as err:
                raise ConfigEntryNotReady(f"Invalid sync schedule: {err}") from err
            days = {
                WEEKDAYS.index(d)
                for d in entry.options.get(
                    CONF_AUTO_SYNC_WEEKDAYS, DEFAULT_AUTO_SYNC_WEEKDAYS
                )
                if d in WEEKDAYS
            }

            async def _handle_timed_sync(now) -> None:
                if (
                    mode == SCHEDULE_WEEKLY
                    and dt_util.as_local(now).weekday() not in days
                ):
                    return
                await _handle_scheduled_sync(now)

            unsubs = [
                async_track_time_change(
                    hass, _handle_timed_sync, hour=h, minute=m, second=0
                )
                for h, m in times
            ]

            def _unsub_all() -> None:
                for unsub in unsubs:
                    unsub()

            entry.runtime_data.unsub_auto_sync = _unsub_all
            _LOGGER.debug(
                "Automatic sync enabled for %s (%s) at %s",
                entry.entry_id,
                mode,
                times,
            )

    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    hass.services.async_register(DOMAIN, SERVICE_SYNC, handle_sync)
    _LOGGER.debug("Service registered: %s.%s", DOMAIN, SERVICE_SYNC)

    entry.async_on_unload(entry.add_update_listener(_async_update_listener))
    return True


async def _async_update_listener(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Reload the entry when options change."""
    await hass.config_entries.async_reload(entry.entry_id)


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)

    if hasattr(entry, "runtime_data") and entry.runtime_data is not None:
        if entry.runtime_data.unsub_auto_sync is not None:
            entry.runtime_data.unsub_auto_sync()

    loaded_entries = hass.data.get(DOMAIN, set())
    loaded_entries.discard(entry.entry_id)
    if not loaded_entries:
        hass.services.async_remove(DOMAIN, SERVICE_SYNC)

    return unload_ok
