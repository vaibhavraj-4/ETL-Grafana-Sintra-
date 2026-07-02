"""
SINTRA Stability Analysis — ETL Pipeline (Layer B)
====================================================
Implements Layer B per the Mandatory Implementation Split document.
All KPIs, scoring, classification and aggregation computed here — NOT in Grafana.

Architecture:
  SOURCE LAYER  → read raw positions (swappable: InfluxDB / API)
  PROCESS LAYER → all KPI logic (MS1-approved formulas, never changes)
  OUTPUT LAYER  → write prepared datasets to local InfluxDB

Grouping: all calculations use (asset_id + layout) to prevent
          cross-layout false jumps (per client 17-Apr-2026).

zone_id: fetched from Tile38 via get_geofence API (enter/exit events).
         If unavailable, zone_id = NULL and zone_stability_5m is skipped.
         Do NOT use device_id as zone proxy (per client 17-Apr-2026).

Config: config.yaml is the single source of truth.
Formulas: Milestone 1 (10-04-26_update.docx).

Cron usage:
  Normal run:  python3 sintra_pipeline.py
               Uses last_run.txt to determine start time.
               Falls back to source_lookback_hours if file missing.
  Force run:   python3 sintra_pipeline.py --force
               Ignores last_run.txt, reprocesses full lookback window.
               Use after outage or for manual reprocessing.
  Verbose run: python3 sintra_pipeline.py --verbose
               Enables per-asset DEBUG logging.

Exit codes:
  0 — success: all stages completed, data written to InfluxDB.
  1 — failure: one or more stages failed, check log for details.
  2 — no data: source returned 0 rows (not an error — tracking may be inactive).

Scaling notes (client feedback 30-Apr-2026):
  - Point 1 IMPLEMENTED: historical stability now batched in one query.
  - Point 2 IMPLEMENTED: API per-container fetching now uses
                         ThreadPoolExecutor (api_max_workers, default 5)
                         with per-request delay (api_request_delay_ms,
                         default 100). Sinfosy confirmed no batch endpoint
                         available. KPI logic unchanged.
  - Point 3 IMPLEMENTED: duplicate exception block removed.
  - Point 4 IMPLEMENTED: per-asset logs moved to DEBUG; --verbose flag added.
  - Point 5 DEFERRED:    zone assignment vectorization (optional per client).

Robustness fixes (30-Apr-2026):
  - InfluxDB client timeouts now explicit and config-driven (default
    raised from the library default ~10s to 120s for source, 60s for target).
  - Stage 1 (raw read) wrapped in retry loop with exponential backoff
    to survive transient network blips against the remote source.
  - Stage 6 writes now batched (target_influx_write_batch_size, default
    5000) with small inter-batch sleep (influx_inter_batch_sleep_ms,
    default 50). Each measurement wrapped in its own try/except so a
    single write failure no longer aborts the rest of Stage 6.

Phase 5A — Asset Map (02-May-2026, Karsten confirmed):
  - NEW: fetch_and_cache_layouts() pulls layout metadata + caches floorplan
         images locally (/var/www/sintra/layouts/). Image handling stays
         outside Grafana per architecture rule.
  - NEW: layout_metadata measurement — one point per layout, refreshed when
         the cache is refreshed.
  - Coordinate scaling verified: API size_x/size_y are in CENTIMETRES and
    match image pixel dimensions 1:1 (CES2026 400x300, LogiMAT 1200x900,
    HF 3000x3000). Grafana scaling: pixel = pos_mm / 10.
"""

import pandas as pd
import numpy as np
import os
import sys
import time
import yaml
import logging
import warnings
import argparse
from abc import ABC, abstractmethod
from datetime import datetime, timezone, timedelta

warnings.filterwarnings('ignore')

# =========================================================================
# LOGGING — timestamped, works correctly in cron log files
# =========================================================================
SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
STATE_FILE = os.path.join(SCRIPT_DIR, 'last_run.txt')

# InfluxDB client timeouts (milliseconds). Override via config.
DEFAULT_SOURCE_INFLUX_TIMEOUT_MS = 120_000   # 2 min — remote, big queries
DEFAULT_TARGET_INFLUX_TIMEOUT_MS = 60_000    # 1 min — local, but engine
                                             # can stall on big batches under
                                             # WAL/cache pressure (bumped
                                             # from 30s after 30-Apr 500
                                             # "writing points: timeout").

# Stage 1 retry policy — transient network/server blips against remote source.
DEFAULT_READ_MAX_ATTEMPTS = 3
DEFAULT_READ_INITIAL_BACKOFF_S = 10

# API source concurrency (Point 2 — Karsten 30-Apr-2026 confirmed).
DEFAULT_API_MAX_WORKERS = 5
DEFAULT_API_REQUEST_DELAY_MS = 100

# Stage 6 write batching — keeps each HTTP request small so the local
# InfluxDB engine doesn't time out while flushing one giant payload.
DEFAULT_INFLUX_WRITE_BATCH_SIZE     = 5000
DEFAULT_INFLUX_INTER_BATCH_SLEEP_MS = 50

# Phase 5A — Layout metadata + image cache defaults.
DEFAULT_LAYOUT_CACHE_DIR        = '/var/www/sintra/layouts'
DEFAULT_LAYOUT_CACHE_MAX_AGE_H  = 24
DEFAULT_LAYOUT_IMAGE_BASE_URL   = 'https://sintra.sinfosy.com/layout_photo'


def setup_logging(verbose=False):
    """Configure logging with timestamps suitable for cron log files.

    Args:
        verbose: If True, sets level to DEBUG (per-asset detail logs).
                 If False, sets level to INFO (summary logs only).
    """
    fmt = logging.Formatter(
        fmt='[%(asctime)s] %(levelname)-5s %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(fmt)
    root = logging.getLogger()
    root.setLevel(logging.DEBUG if verbose else logging.INFO)
    # Clear any pre-existing handlers (important when re-running in same process)
    root.handlers = []
    root.addHandler(handler)


log = logging.getLogger(__name__)


# =========================================================================
# STATE FILE — tracks last successful run for incremental processing
# =========================================================================

def read_last_run():
    """Return the timestamp of the last successful pipeline run, or None."""
    if not os.path.exists(STATE_FILE):
        return None
    try:
        with open(STATE_FILE, 'r') as f:
            ts_str = f.read().strip()
        ts = datetime.fromisoformat(ts_str)
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        return ts
    except Exception as e:
        log.warning(f"Could not read last_run.txt: {e} — will use full lookback")
        return None


def write_last_run(run_start_ts):
    """Write the current run's start timestamp to state file.
    Only called after a successful pipeline completion."""
    try:
        with open(STATE_FILE, 'w') as f:
            f.write(run_start_ts.isoformat())
        log.info(f"  State saved: last_run.txt = {run_start_ts.isoformat()}")
    except Exception as e:
        log.warning(f"  Could not write last_run.txt: {e}")


# =========================================================================
# CONFIG — config.yaml is the single source of truth
# =========================================================================
REQUIRED_KEYS = [
    'conversion_factor',
    'green_threshold_mm', 'yellow_threshold_mm',
    'jump_threshold_50mm', 'jump_threshold_100mm', 'jump_threshold_200mm',
    'weight_jitter', 'weight_jump', 'weight_gap',
    'gap_cap_seconds', 'min_point_count',
    'source_type',
    'target_influx_url', 'target_influx_token',
    'target_influx_org', 'target_influx_bucket',
]

NUMERIC_KEYS = {
    'conversion_factor': int,
    'green_threshold_mm': float, 'yellow_threshold_mm': float,
    'jump_threshold_50mm': float, 'jump_threshold_100mm': float,
    'jump_threshold_200mm': float,
    'weight_jitter': float, 'weight_jump': float, 'weight_gap': float,
    'gap_cap_seconds': float, 'min_point_count': int,
    'source_lookback_hours': int,
    'historical_stability_lookback_days': int,
    # API source concurrency (Point 2)
    'api_max_workers': int,
    'api_request_delay_ms': int,
    # InfluxDB client timeouts (milliseconds)
    'source_influx_timeout_ms': int,
    'target_influx_timeout_ms': int,
    # Stage 1 retry policy
    'read_max_attempts': int,
    'read_initial_backoff_seconds': int,
    # Stage 6 write batching
    'target_influx_write_batch_size': int,
    'influx_inter_batch_sleep_ms': int,
    # Phase 5A — layout cache
    'layout_cache_max_age_hours': int,
}


def load_config(config_path):
    if not config_path or not os.path.exists(config_path):
        raise FileNotFoundError(f"config.yaml not found at {config_path}")
    with open(config_path, 'r') as f:
        config = yaml.safe_load(f) or {}
    for key in list(config.keys()):
        env_val = os.environ.get(f'SINTRA_{key.upper()}')
        if env_val is not None:
            config[key] = env_val
    for key, cast_fn in NUMERIC_KEYS.items():
        if key in config:
            config[key] = cast_fn(config[key])
    missing = [k for k in REQUIRED_KEYS if k not in config]
    if missing:
        raise ValueError(f"Missing required config keys: {missing}")
    return config


# =========================================================================
# INFLUX CLIENT FACTORY — explicit timeouts, single source of truth
# =========================================================================

def make_source_influx_client(config):
    """Build an InfluxDBClient pointed at the SOURCE bucket with an explicit
    timeout. The library default (~10s) is too tight for 72h / 700k+ point
    Flux queries against a remote server."""
    from influxdb_client import InfluxDBClient
    return InfluxDBClient(
        url=config['source_influx_url'],
        token=config['source_influx_token'],
        org=config['source_influx_org'],
        timeout=config.get('source_influx_timeout_ms',
                           DEFAULT_SOURCE_INFLUX_TIMEOUT_MS),
    )


def make_target_influx_client(config):
    """Build an InfluxDBClient pointed at the TARGET bucket with an explicit
    timeout."""
    from influxdb_client import InfluxDBClient
    return InfluxDBClient(
        url=config['target_influx_url'],
        token=config['target_influx_token'],
        org=config['target_influx_org'],
        timeout=config.get('target_influx_timeout_ms',
                           DEFAULT_TARGET_INFLUX_TIMEOUT_MS),
    )


# =========================================================================
# ZONE ENRICHMENT — fetch zone_id from Tile38 via SINTRA API
# =========================================================================

def fetch_zone_events(config, time_from, time_to):
    """Fetch geofence enter/exit events from Tile38 via SINTRA API."""
    import requests
    import hashlib

    if not config.get('api_username') or not config.get('api_password'):
        return {}

    base_url = config.get('api_base_url', 'https://sintra.sinfosy.com')
    timeout = 60

    try:
        login_resp = requests.post(f"{base_url}/apiv3/login", json={
            "username": config['api_username'],
            "password": hashlib.md5(config['api_password'].encode()).hexdigest(),
            "language": "en"
        }, timeout=timeout)
        login_data = login_resp.json()
        if login_data.get("is_error") != 0:
            log.warning("  Zone fetch: API login failed")
            return {}
        token = login_data["token"]
    except Exception as e:
        log.warning(f"  Zone fetch: login error: {e}")
        return {}

    try:
        resp = requests.post(f"{base_url}/apiv3/get_geofence",
            headers={"Authorization": f"Bearer {token}"},
            json={
                "date_from": time_from.strftime("%Y-%m-%d %H:%M:%S"),
                "date_to":   time_to.strftime("%Y-%m-%d %H:%M:%S"),
            }, timeout=timeout)
        data = resp.json()
        if not isinstance(data, dict):
            return {}
        events = data.get("data", [])
    except Exception as e:
        log.warning(f"  Zone fetch: request error: {e}")
        return {}

    if not events:
        return {}

    events_sorted = sorted(events, key=lambda e: e.get('created_at', ''))
    zone_events = []
    for e in events_sorted:
        zone_events.append({
            'timestamp': pd.to_datetime(e.get('created_at'), utc=True),
            'container': str(e.get('container', '')),
            'zone_name': str(e.get('layout_box', '')),
            'action':    str(e.get('detect', '')),
        })

    log.info(f"  Zone fetch: {len(zone_events)} events, "
             f"zones: {sorted(set(e['zone_name'] for e in zone_events))}")
    return zone_events


def assign_zone_ids(raw_df, zone_events):
    """Assign zone_id to raw position data based on geofence events.

    NOTE (client feedback Point 5): this nested-loop approach is correct but
    can be slow on very large datasets. Optional vectorization via
    pd.merge_asof was deferred per client direction.
    """
    if not zone_events:
        return raw_df

    df = raw_df.copy()
    df['zone_id'] = None

    events_df = pd.DataFrame(zone_events)
    events_df = events_df.sort_values('timestamp').reset_index(drop=True)

    for container in df['asset_id'].unique():
        container_events = events_df[events_df['container'] == container].copy()
        if container_events.empty:
            continue

        container_mask = df['asset_id'] == container

        zone_state = []
        for _, evt in container_events.iterrows():
            if evt['action'] == 'enter':
                zone_state.append((evt['timestamp'], evt['zone_name']))
            elif evt['action'] == 'exit':
                zone_state.append((evt['timestamp'], None))

        if not zone_state:
            continue

        zone_state.sort(key=lambda x: x[0])
        for idx in df.loc[container_mask].index:
            pos_time = df.loc[idx, 'timestamp']
            current_zone = None
            for evt_time, zone_name in zone_state:
                if evt_time <= pos_time:
                    current_zone = zone_name
                else:
                    break
            if current_zone:
                df.loc[idx, 'zone_id'] = current_zone

    assigned = df['zone_id'].notna().sum()
    if assigned > 0:
        zones = sorted(df['zone_id'].dropna().unique())
        log.info(f"  Zone assignment: {assigned}/{len(df)} positions -> zones: {zones}")

    return df


# =========================================================================
# LAYOUT METADATA — Phase 5A (Karsten 02-May-2026 confirmed)
# Fetches layout metadata + caches floorplan images for the Asset Map dashboard.
# All image handling lives outside Grafana per client architecture rule.
#
# API: /apiv3_location/get_layout_details (POST + auth_key)
#      Returns: id, description, size_x, size_y (in CM), layout_photo (filename)
# Image URL pattern: https://sintra.sinfosy.com/layout_photo/{filename} (no auth)
# =========================================================================

def fetch_and_cache_layouts(config):
    """Fetch layout metadata from SINTRA API and cache floorplan images locally.

    Calls /apiv3_location/get_layout_details, downloads each layout_photo to
    the cache directory, and returns a list of metadata dicts ready to be
    written to InfluxDB as the layout_metadata measurement.

    Cache policy:
      - Skips download if file exists AND is younger than layout_cache_max_age_hours.
      - Re-downloads if file is missing or stale.
      - Layouts without a layout_photo are still returned (for filter dropdown),
        but with cached_path=None.

    Coordinate scaling note:
      size_x and size_y are returned by the API in CENTIMETRES and match
      the image pixel dimensions 1:1 (verified 02-May-2026 against layouts
      161/164/165). Grafana coordinate scaling: pixel = pos_mm / 10.

    Returns:
        list of dicts, each with:
          layout_id, layout_name, size_x_cm, size_y_cm,
          image_filename, image_type, cached_path, image_url, updated_at
        Empty list on auth/API failure (caller logs and continues).
    """
    import requests
    import hashlib

    if not config.get('api_username') or not config.get('api_password'):
        log.warning("  Layout fetch: API credentials missing — skipping")
        return []

    base_url        = config.get('api_base_url', 'https://sintra.sinfosy.com')
    cache_dir       = config.get('layout_cache_dir', DEFAULT_LAYOUT_CACHE_DIR)
    max_age_hours   = int(config.get('layout_cache_max_age_hours',
                                     DEFAULT_LAYOUT_CACHE_MAX_AGE_H))
    image_base_url  = config.get('layout_image_base_url',
                                 DEFAULT_LAYOUT_IMAGE_BASE_URL)
    timeout         = 30

    # --- Ensure cache dir exists ---
    try:
        os.makedirs(cache_dir, exist_ok=True)
    except Exception as e:
        log.error(f"  Layout fetch: cannot create cache dir {cache_dir}: {e}")
        return []

    # --- Login (MD5 password, returns Bearer token + uid + cid) ---
    try:
        login_resp = requests.post(f"{base_url}/apiv3/login", json={
            "username": config['api_username'],
            "password": hashlib.md5(config['api_password'].encode()).hexdigest(),
            "language": "en"
        }, timeout=timeout)
        login_data = login_resp.json()
        if login_data.get("is_error") != 0:
            log.warning("  Layout fetch: API login failed")
            return []
        token = login_data["token"]
        uid   = int(login_data["user_id"])
        cid   = int(login_data["company_id"])
    except Exception as e:
        log.warning(f"  Layout fetch: login error: {e}")
        return []

    # --- Get layout details ---
    try:
        resp = requests.post(f"{base_url}/apiv3_location/get_layout_details", json={
            "auth_key": token, "user_id": uid, "company_id": cid
        }, timeout=timeout)
        data = resp.json()
        if not isinstance(data, dict):
            log.warning("  Layout fetch: malformed get_layout_details response")
            return []
        layouts_raw = data.get('layouts', [])
    except Exception as e:
        log.warning(f"  Layout fetch: get_layout_details error: {e}")
        return []

    if not layouts_raw:
        log.info("  Layout fetch: no layouts returned")
        return []

    log.info(f"  Layout fetch: {len(layouts_raw)} layouts returned by API")

    # --- Process each layout ---
    now = datetime.now(timezone.utc)
    results = []
    cached_count   = 0
    fresh_count    = 0
    download_count = 0
    error_count    = 0
    no_photo_count = 0

    for lay in layouts_raw:
        layout_id   = str(lay.get('id', '') or '')
        layout_name = str(lay.get('description', '') or '')
        # size_x / size_y come back as strings — cast safely
        try:
            size_x_cm = int(lay.get('size_x') or 0)
            size_y_cm = int(lay.get('size_y') or 0)
        except (ValueError, TypeError):
            size_x_cm = 0
            size_y_cm = 0
        photo_filename = lay.get('layout_photo')

        if not layout_id or not layout_name:
            continue

        # --- No photo: still emit metadata (for dropdown), no image cache ---
        if not photo_filename:
            no_photo_count += 1
            results.append({
                'layout_id':       layout_id,
                'layout_name':     layout_name,
                'size_x_cm':       size_x_cm,
                'size_y_cm':       size_y_cm,
                'image_filename':  None,
                'image_type':      None,
                'cached_path':     None,
                'image_url':       None,
                'updated_at':      now,
            })
            continue

        # --- Determine image type from filename extension ---
        ext = os.path.splitext(photo_filename)[1].lower().lstrip('.')
        image_type = ext if ext in ('png', 'jpg', 'jpeg', 'svg') else 'unknown'

        cached_path = os.path.join(cache_dir, photo_filename)
        image_url   = f"{image_base_url}/{photo_filename}"

        # --- Cache check: file exists AND younger than max_age ---
        needs_download = True
        if os.path.exists(cached_path):
            mtime = datetime.fromtimestamp(os.path.getmtime(cached_path),
                                           tz=timezone.utc)
            age_hours = (now - mtime).total_seconds() / 3600
            if age_hours < max_age_hours:
                needs_download = False
                fresh_count += 1
            else:
                log.debug(f"    {layout_name} ({layout_id}): cache stale "
                          f"({age_hours:.1f}h old), re-downloading")

        # --- Download if needed (no auth required for /layout_photo/) ---
        if needs_download:
            try:
                img_resp = requests.get(image_url, timeout=timeout)
                if img_resp.status_code == 200 and len(img_resp.content) > 0:
                    # Atomic-ish write: temp file then rename
                    tmp_path = cached_path + '.tmp'
                    with open(tmp_path, 'wb') as f:
                        f.write(img_resp.content)
                    os.replace(tmp_path, cached_path)
                    download_count += 1
                    log.debug(f"    {layout_name} ({layout_id}): downloaded "
                              f"{len(img_resp.content)} bytes")
                else:
                    log.warning(f"    {layout_name} ({layout_id}): download "
                                f"failed — HTTP {img_resp.status_code}")
                    error_count += 1
                    # Don't blank cached_path — if a previous download exists,
                    # keep using it. Only blank if the file genuinely isn't there.
                    if not os.path.exists(cached_path):
                        cached_path = None
            except Exception as e:
                log.warning(f"    {layout_name} ({layout_id}): download error: {e}")
                error_count += 1
                if not os.path.exists(cached_path):
                    cached_path = None

        if cached_path and os.path.exists(cached_path):
            cached_count += 1

        results.append({
            'layout_id':      layout_id,
            'layout_name':    layout_name,
            'size_x_cm':      size_x_cm,
            'size_y_cm':      size_y_cm,
            'image_filename': photo_filename,
            'image_type':     image_type,
            'cached_path':    cached_path,
            'image_url':      image_url,
            'updated_at':     now,
        })

    log.info(f"  Layout cache: {cached_count} ready ({fresh_count} fresh, "
             f"{download_count} downloaded), {no_photo_count} without photo, "
             f"{error_count} errored")

    return results


def write_layout_metadata(layouts, config):
    """Write one point per layout to the layout_metadata measurement.

    Tags:   layout_id, layout_name, image_type
    Fields: size_x_cm, size_y_cm, image_filename, image_url,
            cached_path, has_image
    Time:   updated_at (run timestamp)

    Cardinality is bounded by number of layouts (~68 today, all stable IDs),
    so this is safe to write on every run.

    Returns:
        bool — True on success or skip, False on write failure.
    """
    from influxdb_client import Point, WritePrecision
    from influxdb_client.client.write_api import SYNCHRONOUS

    if not layouts:
        log.info("    layout_metadata    : skipped (no layouts to write)")
        return True

    bucket = config['target_influx_bucket']
    org    = config['target_influx_org']
    batch_size = int(config.get('target_influx_write_batch_size',
                                DEFAULT_INFLUX_WRITE_BATCH_SIZE))
    inter_batch_ms = int(config.get('influx_inter_batch_sleep_ms',
                                    DEFAULT_INFLUX_INTER_BATCH_SLEEP_MS))

    client = make_target_influx_client(config)
    try:
        write_api = client.write_api(write_options=SYNCHRONOUS)
        points = []
        for lay in layouts:
            try:
                p = (Point("layout_metadata")
                     .tag("layout_id",   str(lay['layout_id']))
                     .tag("layout_name", str(lay['layout_name']))
                     .tag("image_type",  str(lay.get('image_type') or 'none'))
                     .field("size_x_cm",      int(lay.get('size_x_cm', 0) or 0))
                     .field("size_y_cm",      int(lay.get('size_y_cm', 0) or 0))
                     .field("has_image",      bool(lay.get('cached_path')))
                     .time(lay['updated_at'], WritePrecision.S))

                if lay.get('image_filename'):
                    p = p.field("image_filename", str(lay['image_filename']))
                if lay.get('image_url'):
                    p = p.field("image_url", str(lay['image_url']))
                if lay.get('cached_path'):
                    p = p.field("cached_path", str(lay['cached_path']))

                points.append(p)
            except Exception as build_err:
                log.error(f"    layout_metadata: failed to build point for "
                          f"layout={lay.get('layout_id', '?')}: {build_err}")

        if not points:
            log.warning("    layout_metadata    : no valid points to write")
            return False

        try:
            written = _write_in_batches(write_api, bucket, org, points,
                                        batch_size, inter_batch_ms)
            log.info(f"    layout_metadata    : {written} points written")
            return True
        except Exception as e:
            log.error(f"    layout_metadata    : WRITE FAILED — "
                      f"{type(e).__name__}: {e}")
            return False
    finally:
        client.close()


# =========================================================================
# SOURCE LAYER — swappable raw-data readers
# =========================================================================
class DataSource(ABC):
    @abstractmethod
    def read_raw(self, config, range_start=None) -> pd.DataFrame:
        """range_start: datetime (UTC) — only return data after this time.
        None means use full source_lookback_hours from config."""
        pass


class InfluxDBSource(DataSource):

    def read_raw(self, config, range_start=None) -> pd.DataFrame:
        # query_data_frame builds the frame in the C layer (one pass, no
        # per-record Python objects / dict loop). ~10-50x faster on large
        # reads (754k+ rows) than query() + manual row loop, which page-thrashed
        # on the 24h force window.
        client = make_source_influx_client(config)
        cols = ['timestamp', 'asset_id', 'device_id', 'layout', 'layout_id', 'zone_id', 'x', 'y', 'z']
        try:
            query_api  = client.query_api()
            bucket      = config['source_influx_bucket']
            measurement = config['source_influx_measurement']
            if range_start is not None:
                start_str = range_start.strftime('%Y-%m-%dT%H:%M:%SZ')
                range_clause = f'|> range(start: {start_str})'
            else:
                lookback = config['source_lookback_hours']
                range_clause = f'|> range(start: -{lookback}h)'
            query = f'''
from(bucket: "{bucket}")
  {range_clause}
  |> filter(fn: (r) => r._measurement == "{measurement}")
  |> filter(fn: (r) => r._field == "x" or r._field == "y" or r._field == "z")
  |> pivot(rowKey: ["_time"], columnKey: ["_field"], valueColumn: "_value")
'''
            raw = query_api.query_data_frame(query, org=config['source_influx_org'])
        finally:
            client.close()

        # query_data_frame returns a DataFrame, or a list of them if multiple
        # tables come back — concat to be safe.
        if isinstance(raw, list):
            raw = pd.concat(raw, ignore_index=True) if raw else pd.DataFrame()
        if raw is None or len(raw) == 0:
            return pd.DataFrame(columns=cols)

        df = pd.DataFrame({
            'timestamp': pd.to_datetime(raw['_time'], utc=True),
            'asset_id':  raw.get('container_number', '').astype(str) if 'container_number' in raw else '',
            'device_id': raw.get('closest_device', '').astype(str) if 'closest_device' in raw else '',
            'layout':    raw.get('layout', '').fillna('').astype(str) if 'layout' in raw else '',
            'layout_id': raw.get('layout_id', '').fillna('').astype(str) if 'layout_id' in raw else '',
            'zone_id':   None,
            'x': pd.to_numeric(raw.get('x'), errors='coerce') if 'x' in raw else None,
            'y': pd.to_numeric(raw.get('y'), errors='coerce') if 'y' in raw else None,
            'z': pd.to_numeric(raw.get('z'), errors='coerce') if 'z' in raw else None,
        })
        return df.sort_values(['asset_id', 'timestamp']).reset_index(drop=True)


class APISource(DataSource):
    """
    Fetches locations per container from the SINTRA API.

    Concurrency (client feedback Point 2 — 30-Apr-2026, confirmed by Karsten):
      - No batch endpoint available per Sinfosy confirmation.
      - Uses ThreadPoolExecutor with api_max_workers (default 5).
      - Per-request delay api_request_delay_ms (default 100ms) to limit rate.
      - With 5 workers × 100ms delay → ~50 req/s combined ceiling.
      - Errored fetches logged at WARN; do NOT abort the run.
      - Empty results (legitimate "no data in window") tracked separately
        from errors so the fetch summary is meaningful.
    """

    def read_raw(self, config, range_start=None) -> pd.DataFrame:
        import requests
        import hashlib
        import time as _time
        from concurrent.futures import ThreadPoolExecutor, as_completed

        base_url = config.get('api_base_url', 'https://sintra.sinfosy.com')
        timeout  = 30
        max_workers      = int(config.get('api_max_workers',
                                          DEFAULT_API_MAX_WORKERS))
        request_delay_ms = int(config.get('api_request_delay_ms',
                                          DEFAULT_API_REQUEST_DELAY_MS))
        request_delay_s  = request_delay_ms / 1000.0

        # --- Login (single-threaded, before pool) ---
        log.info("  Logging in to SINTRA API...")
        login_resp = requests.post(f"{base_url}/apiv3/login", json={
            "username": config.get('api_username', ''),
            "password": hashlib.md5(config.get('api_password', '').encode()).hexdigest(),
            "language": "en"
        }, timeout=timeout)
        login_data = login_resp.json()
        if login_data.get("is_error") != 0:
            raise RuntimeError(f"API login failed: {login_data}")

        token = login_data["token"]
        uid   = int(login_data["user_id"])
        cid   = int(login_data["company_id"])
        log.info(f"  API login OK. user_id={uid}")

        # --- Container list (single-threaded, before pool) ---
        resp = requests.post(f"{base_url}/apiv3/show_container_list", json={
            "auth_key": token, "user_id": uid, "company_id": cid
        }, timeout=timeout)
        data = resp.json()
        if not isinstance(data, dict) or 'container_list' not in data:
            raise RuntimeError(f"Invalid container list response: {data}")

        containers = data["container_list"]
        log.info(f"  Found {len(containers)} containers — fetching with "
                 f"{max_workers} workers, {request_delay_ms}ms per-worker delay")

        # --- Compute window boundary once, shared by all workers ---
        if range_start is not None:
            date_from = range_start.strftime("%Y-%m-%d %H:%M:%S")
        else:
            lookback  = config.get('source_lookback_hours', 2)
            date_from = (datetime.now(timezone.utc) - timedelta(hours=lookback)
                         ).strftime("%Y-%m-%d %H:%M:%S")

        # --- Worker function ---
        # Captures token/uid/cid via closure. Read-only — thread-safe.
        # Returns (cn, locations_or_None):
        #   None    → request errored or returned malformed JSON
        #   []      → request succeeded but no points in window (legit empty)
        #   [...]   → request succeeded with data
        def fetch_one(container):
            cn = container["container_number"]
            if request_delay_s > 0:
                _time.sleep(request_delay_s)
            try:
                r = requests.post(f"{base_url}/apiv3_location/get_locations", json={
                    "auth_key": token, "user_id": uid, "company_id": cid,
                    "container_number": cn,
                    "date_from": date_from,
                    "date_to":   "",
                }, timeout=timeout)
                loc_data = r.json()
            except Exception as e:
                log.warning(f"    {cn}: fetch failed — {type(e).__name__}: {e}")
                return cn, None
            if not isinstance(loc_data, dict):
                log.warning(f"    {cn}: malformed response (not a dict)")
                return cn, None
            return cn, (loc_data.get("locations") or [])

        # --- Fan out, collect, classify ---
        all_rows           = []
        with_data_count    = 0
        empty_count        = 0
        errored_count      = 0

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {pool.submit(fetch_one, c): c for c in containers}
            for fut in as_completed(futures):
                cn, locations = fut.result()
                if locations is None:
                    errored_count += 1
                    continue
                if not locations:
                    empty_count += 1
                    continue
                with_data_count += 1
                log.debug(f"    {cn}: {len(locations)} points (since {date_from})")
                for loc in locations:
                    all_rows.append({
                        'timestamp': pd.to_datetime(loc.get('created'), utc=True),
                        'asset_id':  str(cn),
                        'device_id': str(loc.get('closest_device', '')),
                        'layout':    '',
                        'zone_id':   None,
                        'x': loc.get('x'),
                        'y': loc.get('y'),
                        'z': loc.get('z', 0),
                    })

        log.info(f"  API fetch complete: {with_data_count} with data, "
                 f"{empty_count} empty, {errored_count} errored "
                 f"(of {len(containers)} containers)")

        if not all_rows:
            return pd.DataFrame(
                columns=['timestamp', 'asset_id', 'device_id', 'layout', 'zone_id', 'x', 'y', 'z']
            )

        df = pd.DataFrame(all_rows)
        for col in ['x', 'y', 'z']:
            df[col] = pd.to_numeric(df[col], errors='coerce')

        return df.sort_values(['asset_id', 'timestamp']).reset_index(drop=True)


def get_source(config) -> DataSource:
    st = config['source_type']
    if st == 'influxdb':
        return InfluxDBSource()
    if st == 'api':
        return APISource()
    raise ValueError(f"Unknown source_type: {st}. Allowed: 'influxdb', 'api'.")


def read_raw_with_retry(source, config, range_start):
    """Wrap source.read_raw() with retry + exponential backoff for transient
    failures (network blips, server timeouts, brief unavailability).

    Retries are NOT a substitute for proper timeouts — they handle the case
    where the server is momentarily unreachable / slow, not the case where
    a query is genuinely too big. Both layers cooperate:
      - timeout:  bound on a single attempt
      - retry:    bound on total attempts

    Config keys (with defaults):
      read_max_attempts            (default 3)
      read_initial_backoff_seconds (default 10)  — doubles each retry
    """
    max_attempts = config.get('read_max_attempts', DEFAULT_READ_MAX_ATTEMPTS)
    backoff      = config.get('read_initial_backoff_seconds',
                              DEFAULT_READ_INITIAL_BACKOFF_S)

    last_err = None
    for attempt in range(1, max_attempts + 1):
        try:
            return source.read_raw(config, range_start=range_start)
        except KeyboardInterrupt:
            raise  # never swallow Ctrl-C
        except Exception as e:
            last_err = e
            if attempt == max_attempts:
                log.error(f"  Source read failed after {max_attempts} attempts: {e}")
                raise
            log.warning(f"  Source read attempt {attempt}/{max_attempts} failed: "
                        f"{type(e).__name__}: {e}. Retrying in {backoff}s...")
            time.sleep(backoff)
            backoff *= 2

    # Should be unreachable — raise above on final attempt — but kept for safety.
    raise RuntimeError(f"Source read failed: {last_err}")


def lean_current_state_read(config):
    """Stage 7 optimisation: fetch only the LATEST point per asset for current-state.
    Returns same columns as InfluxDBSource.read_raw. None for non-influx (caller falls back)."""
    if config.get('source_type') != 'influxdb':
        return None
    client = make_source_influx_client(config)
    try:
        query_api   = client.query_api()
        bucket      = config['source_influx_bucket']
        measurement = config['source_influx_measurement']
        lookback    = config['source_lookback_hours']
        query = f'from(bucket: "{bucket}") |> range(start: -{lookback}h) |> filter(fn: (r) => r._measurement == "{measurement}") |> filter(fn: (r) => r._field == "x" or r._field == "y" or r._field == "z") |> last() |> pivot(rowKey: ["_time", "container_number", "closest_device", "layout", "layout_id"], columnKey: ["_field"], valueColumn: "_value")'
        tables = query_api.query(query, org=config['source_influx_org'])
        rows = []
        for table in tables:
            for record in table.records:
                rows.append({'timestamp': record.get_time(), 'asset_id': str(record.values.get('container_number', '')), 'device_id': str(record.values.get('closest_device', '')), 'layout': str(record.values.get('layout', '') or ''), 'layout_id': str(record.values.get('layout_id', '') or ''), 'zone_id': None, 'x': record.values.get('x'), 'y': record.values.get('y'), 'z': record.values.get('z')})
    finally:
        client.close()
    if not rows:
        return None
    df = pd.DataFrame(rows)
    df['timestamp'] = pd.to_datetime(df['timestamp'], utc=True)
    for col in ['x', 'y', 'z']:
        df[col] = pd.to_numeric(df[col], errors='coerce')
    return df.sort_values(['asset_id', 'timestamp']).reset_index(drop=True)


# =========================================================================
# PROCESS LAYER — All KPI logic (never changes between source/target)
# Grouping: (asset_id + layout) — no cross-layout deltas
# =========================================================================

GROUP_KEY = ['asset_id', 'layout']


def convert_and_compute_deltas(df, config):
    df = df.copy()
    factor = config['conversion_factor']
    df['x_mm'] = df['x'] * factor
    df['y_mm'] = df['y'] * factor
    df['z_mm'] = df['z'] * factor

    df = df.sort_values(GROUP_KEY + ['timestamp']).reset_index(drop=True)

    df['dx_mm']      = df.groupby(GROUP_KEY)['x_mm'].diff()
    df['dy_mm']      = df.groupby(GROUP_KEY)['y_mm'].diff()
    df['dz_mm']      = df.groupby(GROUP_KEY)['z_mm'].diff()
    df['dist_3d']    = np.sqrt(df['dx_mm']**2 + df['dy_mm']**2 + df['dz_mm']**2)
    df['dt_seconds'] = df.groupby(GROUP_KEY)['timestamp'].diff().dt.total_seconds()

    return df


def aggregate_1min_windows(df, config):
    df['timestamp_bucket'] = df['timestamp'].dt.floor('1min')
    rows = []

    for (asset_id, layout, bucket), group in df.groupby(GROUP_KEY + ['timestamp_bucket']):
        n         = len(group)
        device_id = group['device_id'].mode().iloc[0]

        if 'zone_id' in group.columns and group['zone_id'].notna().any():
            zone_id = group['zone_id'].mode().iloc[0]
        else:
            zone_id = None

        mean_x = group['x_mm'].mean()
        mean_y = group['y_mm'].mean()
        mean_z = group['z_mm'].mean()

        if n > 1:
            jitter_x = group['x_mm'].std(ddof=1)
            jitter_y = group['y_mm'].std(ddof=1)
            jitter_z = group['z_mm'].std(ddof=1)
        else:
            jitter_x = jitter_y = jitter_z = 0.0

        jitter_3d = np.sqrt(jitter_x**2 + jitter_y**2 + jitter_z**2)

        range_x = group['x_mm'].max() - group['x_mm'].min()
        range_y = group['y_mm'].max() - group['y_mm'].min()
        range_z = group['z_mm'].max() - group['z_mm'].min()

        deltas   = group['dist_3d'].dropna()
        jump_50  = int((deltas > config['jump_threshold_50mm']).sum())
        jump_100 = int((deltas > config['jump_threshold_100mm']).sum())
        jump_200 = int((deltas > config['jump_threshold_200mm']).sum())
        max_jump = float(deltas.max()) if len(deltas) > 0 else 0.0

        dt_vals = group['dt_seconds'].dropna()
        max_gap = float(dt_vals.max()) if len(dt_vals) > 0 else 0.0

        if n < config['min_point_count']:
            stability_score = None
            stability_class = 'UNKNOWN'
        else:
            gap_capped = min(max_gap, config['gap_cap_seconds'])
            raw = (100.0
                   - jitter_3d  * config['weight_jitter']
                   - jump_100   * config['weight_jump']
                   - gap_capped * config['weight_gap'])
            stability_score = round(max(0.0, min(100.0, raw)), 2)

            if jitter_3d <= config['green_threshold_mm']:
                stability_class = 'GREEN'
            elif jitter_3d <= config['yellow_threshold_mm']:
                stability_class = 'YELLOW'
            else:
                stability_class = 'RED'

        rows.append({
            'timestamp_bucket':  bucket,
            'asset_id':          str(asset_id),
            'device_id':         str(device_id),
            'layout':            str(layout),
            'zone_id':           zone_id,
            'point_count':       n,
            'mean_x':            round(mean_x, 1),
            'mean_y':            round(mean_y, 1),
            'mean_z':            round(mean_z, 1),
            'jitter_x':          round(jitter_x, 3),
            'jitter_y':          round(jitter_y, 3),
            'jitter_z':          round(jitter_z, 3),
            'jitter_3d':         round(jitter_3d, 3),
            'range_x':           round(range_x, 1),
            'range_y':           round(range_y, 1),
            'range_z':           round(range_z, 1),
            'jump_count_50mm':   jump_50,
            'jump_count_100mm':  jump_100,
            'jump_count_200mm':  jump_200,
            'max_jump':          round(max_jump, 2),
            'max_gap_seconds':   round(max_gap, 3),
            'stability_score':   stability_score,
            'stability_class':   stability_class,
        })

    return pd.DataFrame(rows)


def aggregate_device_5m(asset_1m, config):
    df = asset_1m.copy()
    df['timestamp_bucket'] = pd.to_datetime(df['timestamp_bucket'], utc=True)
    df['bucket_5m']        = df['timestamp_bucket'].dt.floor('5min')

    rows = []
    for (device_id, bucket), grp in df.groupby(['device_id', 'bucket_5m']):
        scored     = grp[grp['stability_score'].notna()]
        avg_jitter = round(scored['jitter_3d'].mean(), 3)         if len(scored) > 0 else None
        avg_score  = round(scored['stability_score'].mean(), 2)   if len(scored) > 0 else None
        asset_count   = grp['asset_id'].nunique()
        problematic   = (scored[scored['stability_class'].isin(['RED', 'YELLOW'])]
                         ['asset_id'].nunique() if len(scored) > 0 else 0)
        total_points  = int(grp['point_count'].sum())
        visibility    = round(len(scored) / len(grp) * 100, 1) if len(grp) > 0 else 0.0

        if avg_jitter is None:
            status = 'UNKNOWN'
        elif avg_jitter <= config['green_threshold_mm']:
            status = 'GOOD'
        elif avg_jitter <= config['yellow_threshold_mm']:
            status = 'DEGRADED'
        else:
            status = 'POOR'

        rows.append({
            'timestamp_bucket':       bucket,
            'device_id':              device_id,
            'avg_jitter_3d':          avg_jitter,
            'avg_stability_score':    avg_score,
            'asset_count':            asset_count,
            'problematic_asset_count': problematic,
            'visibility_percent':     visibility,
            'point_count':            total_points,
            'device_status':          status,
        })

    return pd.DataFrame(rows).sort_values(
        ['device_id', 'timestamp_bucket']
    ).reset_index(drop=True)


def aggregate_zone_5m(asset_1m, config):
    df = asset_1m.copy()

    if not df['zone_id'].notna().any():
        log.info("  zone_id not yet available — skipping zone aggregation")
        return pd.DataFrame(columns=[
            'timestamp_bucket', 'zone_id', 'avg_jitter_3d', 'avg_stability_score',
            'red_asset_count', 'yellow_asset_count', 'green_asset_count',
            'visibility_percent', 'coverage_score', 'severity',
        ])

    df['timestamp_bucket'] = pd.to_datetime(df['timestamp_bucket'], utc=True)
    df['bucket_5m']        = df['timestamp_bucket'].dt.floor('5min')

    rows = []
    for (zone, bucket), grp in df.groupby(['zone_id', 'bucket_5m']):
        scored     = grp[grp['stability_score'].notna()]
        avg_jitter = round(scored['jitter_3d'].mean(), 3)       if len(scored) > 0 else None
        avg_score  = round(scored['stability_score'].mean(), 2) if len(scored) > 0 else None
        red        = (scored[scored['stability_class'] == 'RED']['asset_id'].nunique()
                      if len(scored) > 0 else 0)
        yellow     = (scored[scored['stability_class'] == 'YELLOW']['asset_id'].nunique()
                      if len(scored) > 0 else 0)
        green      = (scored[scored['stability_class'] == 'GREEN']['asset_id'].nunique()
                      if len(scored) > 0 else 0)
        visibility    = round(len(scored) / len(grp) * 100, 1) if len(grp) > 0 else 0.0
        total_assets  = grp['asset_id'].nunique()
        coverage      = round(green / total_assets * 100, 1)   if total_assets > 0 else 0.0
        severity      = 'HIGH' if red > 0 else ('MEDIUM' if yellow > 0 else 'LOW')

        rows.append({
            'timestamp_bucket':    bucket,
            'zone_id':             zone,
            'avg_jitter_3d':       avg_jitter,
            'avg_stability_score': avg_score,
            'red_asset_count':     red,
            'yellow_asset_count':  yellow,
            'green_asset_count':   green,
            'visibility_percent':  visibility,
            'coverage_score':      coverage,
            'severity':            severity,
        })

    return pd.DataFrame(rows).sort_values(
        ['zone_id', 'timestamp_bucket']
    ).reset_index(drop=True)


# =========================================================================
# ASSET CURRENT STATE — Phase 5A  (Karsten 28-Apr feedback applied)
# One row per asset (in its CURRENT layout) with latest position,
# visibility, stability. Designed for the Asset Map dashboard.
# =========================================================================

VISIBILITY_DEFAULTS = {
    'visible_max_seconds': 60,
    'recently_missing_max_seconds': 300,   # 5 min
    'missing_max_seconds': 1800,           # 30 min
}

# Default lookback for historical stability fallback (used when current
# window has no classified stability for an asset). 7 days is generous
# enough to cover weekend gaps; can be overridden via config.
HISTORICAL_STABILITY_LOOKBACK_DAYS = 7


def fetch_historical_stability_batch(config):
    """Client feedback Point 1 — IMPLEMENTED.

    Replaces per-asset InfluxDB queries with a single batched query that
    returns the last classified stability for every (asset_id, layout) seen
    in the lookback window.

    Returns:
        dict mapping (asset_id, layout) -> (stability_score, stability_class)
        Empty dict on failure (caller falls back to UNKNOWN).
    """
    lookback_days = config.get(
        'historical_stability_lookback_days',
        HISTORICAL_STABILITY_LOOKBACK_DAYS,
    )

    # One Flux query: group by (asset_id, layout), take the most recent
    # row per group where stability_class != 'UNKNOWN'. This pulls every
    # asset's last-known classified score in a single round trip.
    flux = f'''
from(bucket: "{config['target_influx_bucket']}")
  |> range(start: -{lookback_days}d)
  |> filter(fn: (r) => r._measurement == "asset_stability_1m")
  |> filter(fn: (r) => r._field == "stability_score")
  |> filter(fn: (r) => r.stability_class != "UNKNOWN")
  |> group(columns: ["asset_id", "layout"])
  |> last()
'''

    lookup = {}
    client = None
    try:
        client = make_target_influx_client(config)
        query_api = client.query_api()
        tables = query_api.query(flux, org=config['target_influx_org'])

        for table in tables:
            for record in table.records:
                aid    = str(record.values.get('asset_id', ''))
                layout = str(record.values.get('layout', ''))
                klass  = str(record.values.get('stability_class', 'UNKNOWN'))
                score  = record.get_value()
                if aid:
                    lookup[(aid, layout)] = (score, klass)
    except Exception as e:
        log.warning(f"  Historical stability batch fetch failed: {e}")
        return {}
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass

    log.info(f"  Historical stability: cached {len(lookup)} (asset, layout) entries "
             f"from last {lookback_days}d")
    return lookup


def compute_asset_current_state(raw_df, asset_1m, config, run_start,
                                historical_stability=None):
    """Compute the latest state for each asset.

    Karsten 28-Apr feedback applied:
      - Point 1: layout_id (numeric) AND layout_name (human-readable) both stored
      - Point 2: each asset appears ONCE, in its CURRENT/most-recent layout
      - Point 4: zone_id defaults to 'unknown' when not assigned

    Client 30-Apr feedback applied:
      - Point 1: stability fallback now uses pre-fetched batch lookup
                 (historical_stability dict) instead of per-asset queries.
      - Point 4: per-asset detail logs moved to log.debug().

    Args:
        historical_stability: dict from fetch_historical_stability_batch().
                              If None, fallback returns UNKNOWN.
    """
    factor = config['conversion_factor']
    if historical_stability is None:
        historical_stability = {}

    # Visibility thresholds — config-driven with defaults
    vis_visible = config.get('visibility_visible_seconds',
                             VISIBILITY_DEFAULTS['visible_max_seconds'])
    vis_recent  = config.get('visibility_recently_missing_seconds',
                             VISIBILITY_DEFAULTS['recently_missing_max_seconds'])
    vis_missing = config.get('visibility_missing_seconds',
                             VISIBILITY_DEFAULTS['missing_max_seconds'])

    rows = []
    for (asset_id, layout), group in raw_df.groupby(['asset_id', 'layout']):
        # --- Latest raw position ---
        latest = group.sort_values('timestamp').iloc[-1]
        last_seen_at = latest['timestamp']
        seconds_since = max(0, (run_start - last_seen_at).total_seconds())

        # --- Position in mm ---
        pos_x = float(latest['x']) * factor
        pos_y = float(latest['y']) * factor
        pos_z = float(latest['z']) * factor if pd.notna(latest.get('z')) else 0.0

        # --- Visibility status ---
        if seconds_since <= vis_visible:
            vis_status = 'VISIBLE'
        elif seconds_since <= vis_recent:
            vis_status = 'RECENTLY_MISSING'
        elif seconds_since <= vis_missing:
            vis_status = 'MISSING'
        else:
            vis_status = 'LOST'

        # --- Device, zone, layout_id from latest position ---
        device_id  = str(latest.get('device_id', ''))
        zone_id    = latest.get('zone_id', None)
        layout_id  = str(latest.get('layout_id', '')) if 'layout_id' in latest.index else ''

        # --- Latest stability from current run's asset_stability_1m ---
        # Prefer current window data; skip UNKNOWN (partial) windows.
        asset_win = asset_1m[
            (asset_1m['asset_id'] == str(asset_id)) &
            (asset_1m['layout'] == str(layout))
        ]
        scored_win = (asset_win[asset_win['stability_class'] != 'UNKNOWN']
                      if len(asset_win) > 0 else pd.DataFrame())

        if len(scored_win) > 0:
            last_win = scored_win.sort_values('timestamp_bucket').iloc[-1]
            stab_score = last_win.get('stability_score', None)
            stab_class = str(last_win.get('stability_class', 'UNKNOWN'))
        else:
            # Fallback: use pre-fetched historical lookup (batched, O(1) here)
            key = (str(asset_id), str(layout))
            if key in historical_stability:
                stab_score, stab_class = historical_stability[key]
            else:
                stab_score = None
                stab_class = 'UNKNOWN'

        # --- Point count last 5 min (sourced from asset_1m; lean current-state
        #     read returns one row per asset so raw-row counting is not possible) ---
        five_min_ago = run_start - timedelta(minutes=5)
        if len(asset_win) > 0 and 'point_count' in asset_win.columns:
            recent_pc = asset_win[asset_win['timestamp_bucket'] >= five_min_ago]
            point_count_5m = int(recent_pc['point_count'].sum()) if len(recent_pc) > 0 else 0
        else:
            point_count_5m = len(group[group['timestamp'] >= five_min_ago])

        # --- Max gap last 5 min ---
        recent_win = (asset_win[asset_win['timestamp_bucket'] >= five_min_ago]
                      if len(asset_win) > 0 else pd.DataFrame())
        if len(recent_win) > 0 and 'max_gap_seconds' in recent_win.columns:
            max_gap_5m = float(recent_win['max_gap_seconds'].max())
        else:
            max_gap_5m = 0.0

        rows.append({
            'asset_id':           str(asset_id),
            'layout_id':          layout_id,                 # Karsten point 1: numeric id
            'layout_name':        str(layout),               # Karsten point 1: human-readable
            'device_id':          device_id,
            'zone_id':            zone_id,
            'stability_class':    stab_class,
            'visibility_status':  vis_status,
            'pos_x_mm':           round(pos_x, 1),
            'pos_y_mm':           round(pos_y, 1),
            'pos_z_mm':           round(pos_z, 1),
            'stability_score':    stab_score,
            'seconds_since_seen': int(round(seconds_since)),
            'max_gap_seconds_5m': round(max_gap_5m, 3),
            'point_count_last_5m': point_count_5m,
            'last_seen_at':       last_seen_at.isoformat(),
            'updated_at':         run_start.isoformat(),
            # Future-proofing (Phase 5B+)
            'latitude':           None,
            'longitude':          None,
            'altitude':           None,
            'coordinate_source':  'LOCAL',
            'coordinate_transform_version': None,
        })

    result = pd.DataFrame(rows)

    # --- Karsten point 2: dedup so each asset appears in only its CURRENT layout ---
    if len(result) > 0:
        before_dedup = len(result)
        # Use last_seen_at as ISO string — string sort works for UTC ISO timestamps
        result = (
            result
            .sort_values('last_seen_at', ascending=False)
            .drop_duplicates(subset=['asset_id'], keep='first')
            .reset_index(drop=True)
        )
        if before_dedup != len(result):
            log.info(f"  Deduplicated to one layout per asset: "
                     f"{before_dedup} → {len(result)} rows "
                     f"(latest layout wins)")

    if len(result) > 0:
        # --- Client point 4: summary at INFO, per-asset detail at DEBUG ---
        log.info(f"  {len(result)} assets in current state")

        vis_counts  = result['visibility_status'].value_counts().to_dict()
        stab_counts = result['stability_class'].value_counts().to_dict()
        log.info(f"    Visibility : "
                 + ", ".join(f"{k}={v}" for k, v in sorted(vis_counts.items())))
        log.info(f"    Stability  : "
                 + ", ".join(f"{k}={v}" for k, v in sorted(stab_counts.items())))

        # Top problematic assets at INFO (worst 5 by seconds_since_seen
        # among RED/MISSING/LOST). Useful for ops without flooding logs.
        problematic = result[
            result['stability_class'].isin(['RED', 'YELLOW']) |
            result['visibility_status'].isin(['MISSING', 'LOST'])
        ]
        if len(problematic) > 0:
            top = problematic.nlargest(5, 'seconds_since_seen')
            log.info(f"    Top {len(top)} problematic assets:")
            for _, r in top.iterrows():
                log.info(f"      {r['asset_id']} ({r['layout_name']}): "
                         f"{r['visibility_status']}, {r['stability_class']}, "
                         f"seen {r['seconds_since_seen']}s ago")

        # Per-asset detail only at DEBUG
        for _, r in result.iterrows():
            log.debug(f"    {r['asset_id']} ({r['layout_name']}, id={r['layout_id']}): "
                      f"{r['visibility_status']}, {r['stability_class']}, "
                      f"seen {r['seconds_since_seen']}s ago, "
                      f"pos=({r['pos_x_mm']:.0f}, {r['pos_y_mm']:.0f}, {r['pos_z_mm']:.0f})")

    return result


# MIA carry-forward (Karsten 18-Jun): persist previously-seen assets as LOST.
def fetch_previous_snapshot(config):
    # last asset_current_state row per asset_id from the target bucket.
    flux = f'''
from(bucket: "{config['target_influx_bucket']}")
  |> range(start: -90d)
  |> filter(fn: (r) => r._measurement == "asset_current_state")
  |> filter(fn: (r) => r._field == "last_seen_at" or r._field == "pos_x_mm" or r._field == "pos_y_mm" or r._field == "pos_z_mm" or r._field == "stability_score")
  |> last()
  |> pivot(rowKey: ["asset_id", "device_id", "zone_id", "layout_id", "layout_name", "stability_class", "visibility_status"], columnKey: ["_field"], valueColumn: "_value")
'''
    snapshot = {}
    client = None
    try:
        client = make_target_influx_client(config)
        tables = client.query_api().query(flux, org=config['target_influx_org'])
        for table in tables:
            for rec in table.records:
                aid = str(rec.values.get('asset_id', ''))
                lsa = rec.values.get('last_seen_at')
                if not aid or lsa is None:
                    continue
                row = {
                    'asset_id':        aid,
                    'device_id':       str(rec.values.get('device_id', '') or ''),
                    'zone_id':         str(rec.values.get('zone_id', 'unknown') or 'unknown'),
                    'layout_id':       str(rec.values.get('layout_id', '') or ''),
                    'layout_name':     str(rec.values.get('layout_name', '') or ''),
                    'stability_class': str(rec.values.get('stability_class', 'UNKNOWN') or 'UNKNOWN'),
                    'last_seen_epoch': float(lsa),
                    'pos_x_mm':        float(rec.values.get('pos_x_mm') or 0.0),
                    'pos_y_mm':        float(rec.values.get('pos_y_mm') or 0.0),
                    'pos_z_mm':        float(rec.values.get('pos_z_mm') or 0.0),
                    'stability_score': rec.values.get('stability_score'),
                }
                prev = snapshot.get(aid)
                if prev is None or row['last_seen_epoch'] >= prev['last_seen_epoch']:
                    snapshot[aid] = row
    except Exception as e:
        log.warning(f"  Carry-forward: previous snapshot fetch failed: {e}")
        return {}
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
    return snapshot
def merge_carry_forward(current_state, config, run_start):
    # Re-emit previously-seen assets absent from current_state as LOST.
    if current_state is None or len(current_state) == 0:
        return current_state
    prev = fetch_previous_snapshot(config)
    if not prev:
        return current_state
    present = set(current_state['asset_id'].astype(str))
    carried = []
    for aid, p in prev.items():
        if aid in present:
            continue
        last_seen = datetime.fromtimestamp(p['last_seen_epoch'], tz=timezone.utc)
        secs = max(0, (run_start - last_seen).total_seconds())
        score = p.get('stability_score')
        if score is not None and pd.isna(score):
            score = None
        carried.append({
            'asset_id': aid, 'layout_id': p['layout_id'], 'layout_name': p['layout_name'],
            'device_id': p['device_id'], 'zone_id': p['zone_id'],
            'stability_class': p['stability_class'], 'visibility_status': 'LOST',
            'pos_x_mm': round(p['pos_x_mm'], 1), 'pos_y_mm': round(p['pos_y_mm'], 1),
            'pos_z_mm': round(p['pos_z_mm'], 1), 'stability_score': score,
            'seconds_since_seen': int(round(secs)), 'max_gap_seconds_5m': 0.0,
            'point_count_last_5m': 0, 'last_seen_at': last_seen.isoformat(),
            'updated_at': run_start.isoformat(), 'latitude': None, 'longitude': None,
            'altitude': None, 'coordinate_source': 'CARRIED_FORWARD',
            'coordinate_transform_version': None,
        })
    if carried:
        current_state = pd.concat([current_state, pd.DataFrame(carried)], ignore_index=True)
        log.info(f"  Carry-forward: kept {len(carried)} previously-seen asset(s) as LOST (now {len(current_state)} total)")
    return current_state


def write_asset_current_state(current_state_df, config):
    """Safe latest-state write pattern (Karsten 28-Apr point 3):
    1. Skip entirely if new snapshot is empty (preserve previous snapshot)
    2. Build and validate ALL points first (catches errors before any DB change)
    3. Skip if no valid points could be built
    4. Write new snapshot FIRST (in batches — 30-Apr robustness fix)
    5. Only delete previous data after successful write
    6. Log every failure clearly with context

    Client feedback Point 3 IMPLEMENTED: removed duplicate exception block
    on the delete operation (was unreachable dead code).
    """
    from influxdb_client import Point, WritePrecision
    from influxdb_client.client.write_api import SYNCHRONOUS

    # GUARD 1 — Empty input: preserve previous snapshot
    if current_state_df is None or len(current_state_df) == 0:
        log.warning("    asset_current_state: SKIPPED — new snapshot is empty. "
                    "Previous snapshot preserved.")
        return

    bucket = config['target_influx_bucket']
    org    = config['target_influx_org']

    client = make_target_influx_client(config)

    try:
        write_api = client.write_api(write_options=SYNCHRONOUS)

        # STEP 1 — Build all points first (validates data before any DB change)
        points = []
        build_errors = 0
        for _, row in current_state_df.iterrows():
            try:
                # Karsten point 4: zone_id defaults to 'unknown' when missing
                zone_val = row.get('zone_id')
                if zone_val is None or (isinstance(zone_val, float) and pd.isna(zone_val)):
                    zone_val = 'unknown'

                p = (Point("asset_current_state")
                     .tag("asset_id",          str(row['asset_id']))
                     .tag("device_id",         str(row.get('device_id', '')))
                     .tag("zone_id",           str(zone_val))
                     .tag("layout_id",         str(row['layout_id']))      # Karsten 1: numeric
                     .tag("layout_name",       str(row['layout_name']))    # Karsten 1: readable
                     .tag("stability_class",   str(row['stability_class']))
                     .tag("visibility_status", str(row['visibility_status']))

                     .field("pos_x_mm",             float(row['pos_x_mm']))
                     .field("pos_y_mm",             float(row['pos_y_mm']))
                     .field("pos_z_mm",             float(row['pos_z_mm']))
                     .field("height_mm",            float(row['pos_z_mm']))
                     .field("seconds_since_seen",   int(row['seconds_since_seen']))
                     .field("max_gap_seconds_5m",   float(row['max_gap_seconds_5m']))
                     .field("point_count_last_5m", int(row['point_count_last_5m']))
                     .field("last_seen_at",         int(pd.to_datetime(row['last_seen_at'], utc=True).timestamp()))
                     .field("updated_at",           int(pd.to_datetime(row['updated_at'], utc=True).timestamp()))
                     .time(pd.to_datetime(row['updated_at'], utc=True), WritePrecision.S))

                # coordinate_source as field (not tag — it's metadata, not a filter axis)
                if row.get('coordinate_source'):
                    p = p.field("coordinate_source", str(row['coordinate_source']))

                # Optional fields
                if row.get('stability_score') is not None and not pd.isna(row.get('stability_score')):
                    p = p.field("stability_score", float(row['stability_score']))
                if row.get('latitude') is not None and not pd.isna(row.get('latitude')):
                    p = p.field("latitude", float(row['latitude']))
                if row.get('longitude') is not None and not pd.isna(row.get('longitude')):
                    p = p.field("longitude", float(row['longitude']))
                if row.get('altitude') is not None and not pd.isna(row.get('altitude')):
                    p = p.field("altitude", float(row['altitude']))
                if row.get('coordinate_transform_version') is not None:
                    p = p.field("coordinate_transform_version",
                                str(row['coordinate_transform_version']))

                points.append(p)
            except Exception as build_err:
                build_errors += 1
                log.error(f"    asset_current_state: failed to build point for "
                          f"asset={row.get('asset_id', '?')}: {build_err}")

        # GUARD 2 — No valid points: preserve previous snapshot
        if len(points) == 0:
            log.error("    asset_current_state: SKIPPED — no valid points to write "
                      f"({build_errors} build errors). Previous snapshot preserved.")
            return

        if build_errors > 0:
            log.warning(f"    asset_current_state: built {len(points)} points "
                        f"({build_errors} skipped due to errors)")

        # STEP 2 — Write new snapshot FIRST, in batches (30-Apr robustness fix)
        try:
            batch_size = int(config.get('target_influx_write_batch_size',
                                        DEFAULT_INFLUX_WRITE_BATCH_SIZE))
            inter_batch_ms = int(config.get('influx_inter_batch_sleep_ms',
                                            DEFAULT_INFLUX_INTER_BATCH_SLEEP_MS))
            written = _write_in_batches(write_api, bucket, org, points,
                                        batch_size, inter_batch_ms)
            log.info(f"    asset_current_state: wrote {written} new points")
        except Exception as write_err:
            log.error(f"    asset_current_state: WRITE FAILED — {write_err}. "
                      "Previous snapshot preserved.")
            return

        # STEP 3 — Only delete OLD data after successful write
        # Cutoff = 1 second before the new snapshot's timestamp, so we
        # don't accidentally delete the data we just wrote.
        # (Client point 3: single exception block — duplicate removed.)
        try:
            new_snapshot_ts = min(
                pd.to_datetime(row['updated_at'], utc=True)
                for _, row in current_state_df.iterrows()
            )
            cutoff = new_snapshot_ts - timedelta(seconds=1)

            delete_api = client.delete_api()
            delete_api.delete(
                start=cutoff - timedelta(hours=1),
                stop=cutoff,
                predicate='_measurement="asset_current_state"',
                bucket=bucket,
                org=org
            )
            log.info(f"    asset_current_state: cleared previous snapshot "
                     f"(deleted everything before {cutoff.isoformat()})")
        except Exception as del_err:
            log.error(f"    asset_current_state: DELETE OF OLD DATA FAILED — {del_err}. "
                      "New snapshot is in place; old data may still exist. "
                      "Manual cleanup may be required.")
            # Don't fail the function — the new data is in. That's the priority.

    finally:
        client.close()


# =========================================================================
# OUTPUT LAYER
# =========================================================================

def _write_in_batches(write_api, bucket, org, points, batch_size,
                      inter_batch_ms=DEFAULT_INFLUX_INTER_BATCH_SLEEP_MS):
    """Write points in chunks. Synchronous — each batch is committed before
    the next one starts. Small inter-batch sleep gives the engine a chance
    to drain its WAL on busy servers.

    Args:
        write_api:       influxdb_client write API instance (SYNCHRONOUS mode)
        bucket:          target bucket name
        org:             target org name
        points:          list of Point objects
        batch_size:      max points per write request (e.g. 5000)
        inter_batch_ms:  sleep between batches in ms (e.g. 50)

    Returns:
        Number of points actually written. Caller should catch any exception
        from this function — failures interrupt the batch loop.
    """
    if not points:
        return 0
    written = 0
    n = len(points)
    for i in range(0, n, batch_size):
        chunk = points[i:i + batch_size]
        write_api.write(bucket=bucket, org=org, record=chunk)
        written += len(chunk)
        # Cheap insurance: give the engine a moment to drain on busy servers.
        if i + batch_size < n and inter_batch_ms > 0:
            time.sleep(inter_batch_ms / 1000.0)
    return written


def write_to_influxdb(asset_1m, device_5m, zone_5m, config):
    """Write the three Phase 1-4 measurements. Each measurement is written
    in its own try/except so a single failure no longer aborts the rest of
    Stage 6 (30-Apr robustness fix). Each write is batched.

    Returns:
        dict of {measurement: success_bool} for diagnostics. The caller can
        inspect this to decide whether the run should still be considered
        a success — at present, we treat any successful write as good enough
        to update last_run.txt.
    """
    from influxdb_client import Point, WritePrecision
    from influxdb_client.client.write_api import SYNCHRONOUS

    client    = make_target_influx_client(config)
    write_api = client.write_api(write_options=SYNCHRONOUS)
    bucket    = config['target_influx_bucket']
    org       = config['target_influx_org']
    batch_size = int(config.get('target_influx_write_batch_size',
                                DEFAULT_INFLUX_WRITE_BATCH_SIZE))
    inter_batch_ms = int(config.get('influx_inter_batch_sleep_ms',
                                    DEFAULT_INFLUX_INTER_BATCH_SLEEP_MS))

    results = {}

    try:
        # --- asset_stability_1m ---
        try:
            points = []
            for _, row in asset_1m.iterrows():
                p = (Point("asset_stability_1m")
                     .tag("asset_id",         str(row['asset_id']))
                     .tag("device_id",        str(row['device_id']))
                     .tag("stability_class",  str(row['stability_class']))
                     .tag("layout",           str(row['layout']))
                     .field("point_count",       int(row['point_count']))
                     .field("mean_x",            float(row['mean_x']))
                     .field("mean_y",            float(row['mean_y']))
                     .field("mean_z",            float(row['mean_z']))
                     .field("jitter_x",          float(row['jitter_x']))
                     .field("jitter_y",          float(row['jitter_y']))
                     .field("jitter_z",          float(row['jitter_z']))
                     .field("jitter_3d",         float(row['jitter_3d']))
                     .field("range_x",           float(row['range_x']))
                     .field("range_y",           float(row['range_y']))
                     .field("range_z",           float(row['range_z']))
                     .field("jump_count_50mm",   int(row['jump_count_50mm']))
                     .field("jump_count_100mm",  int(row['jump_count_100mm']))
                     .field("jump_count_200mm",  int(row['jump_count_200mm']))
                     .field("max_jump",          float(row['max_jump']))
                     .field("max_gap_seconds",   float(row['max_gap_seconds']))
                     .time(pd.to_datetime(row['timestamp_bucket'], utc=True), WritePrecision.S))
                if row['stability_score'] is not None and not pd.isna(row['stability_score']):
                    p = p.field("stability_score", float(row['stability_score']))
                if row.get('zone_id') is not None and not pd.isna(row.get('zone_id')):
                    p = p.tag("zone_id", str(row['zone_id']))
                points.append(p)

            written = _write_in_batches(write_api, bucket, org, points,
                                        batch_size, inter_batch_ms)
            n_batches = (len(points) + batch_size - 1) // batch_size if points else 0
            log.info(f"    asset_stability_1m : {written} points written "
                     f"({n_batches} batch{'es' if n_batches != 1 else ''})")
            results['asset_stability_1m'] = True
        except Exception as e:
            log.error(f"    asset_stability_1m : WRITE FAILED — "
                      f"{type(e).__name__}: {e}")
            results['asset_stability_1m'] = False

        # --- device_quality_5m ---
        try:
            points = []
            for _, row in device_5m.iterrows():
                p = (Point("device_quality_5m")
                     .tag("device_id",     str(row['device_id']))
                     .tag("device_status", str(row['device_status']))
                     .field("asset_count",              int(row['asset_count']))
                     .field("problematic_asset_count",  int(row['problematic_asset_count']))
                     .field("visibility_percent",       float(row['visibility_percent']))
                     .field("point_count",              int(row['point_count']))
                     .time(pd.to_datetime(row['timestamp_bucket'], utc=True), WritePrecision.S))
                if row['avg_jitter_3d'] is not None and not pd.isna(row['avg_jitter_3d']):
                    p = p.field("avg_jitter_3d",       float(row['avg_jitter_3d']))
                if row['avg_stability_score'] is not None and not pd.isna(row['avg_stability_score']):
                    p = p.field("avg_stability_score", float(row['avg_stability_score']))
                points.append(p)

            written = _write_in_batches(write_api, bucket, org, points,
                                        batch_size, inter_batch_ms)
            log.info(f"    device_quality_5m  : {written} points written")
            results['device_quality_5m'] = True
        except Exception as e:
            log.error(f"    device_quality_5m  : WRITE FAILED — "
                      f"{type(e).__name__}: {e}")
            results['device_quality_5m'] = False

        # --- zone_stability_5m ---
        try:
            if len(zone_5m) > 0:
                points = []
                for _, row in zone_5m.iterrows():
                    p = (Point("zone_stability_5m")
                         .tag("zone_id",  str(row['zone_id']))
                         .tag("severity", str(row['severity']))
                         .field("red_asset_count",    int(row['red_asset_count']))
                         .field("yellow_asset_count", int(row['yellow_asset_count']))
                         .field("green_asset_count",  int(row['green_asset_count']))
                         .field("visibility_percent", float(row['visibility_percent']))
                         .field("coverage_score",     float(row['coverage_score']))
                         .time(pd.to_datetime(row['timestamp_bucket'], utc=True), WritePrecision.S))
                    if row['avg_jitter_3d'] is not None and not pd.isna(row['avg_jitter_3d']):
                        p = p.field("avg_jitter_3d",       float(row['avg_jitter_3d']))
                    if row['avg_stability_score'] is not None and not pd.isna(row['avg_stability_score']):
                        p = p.field("avg_stability_score", float(row['avg_stability_score']))
                    points.append(p)

                written = _write_in_batches(write_api, bucket, org, points,
                                            batch_size, inter_batch_ms)
                log.info(f"    zone_stability_5m  : {written} points written")
                results['zone_stability_5m'] = True
            else:
                log.info("    zone_stability_5m  : skipped (no zone data)")
                results['zone_stability_5m'] = True   # not a failure
        except Exception as e:
            log.error(f"    zone_stability_5m  : WRITE FAILED — "
                      f"{type(e).__name__}: {e}")
            results['zone_stability_5m'] = False

    finally:
        client.close()

    failed = [k for k, v in results.items() if not v]
    if failed:
        log.warning(f"    Partial write success — failed: {failed}")
    return results


# =========================================================================
# MAIN
# =========================================================================

def main():
    # --- Argument parsing ---
    parser = argparse.ArgumentParser(
        description='SINTRA ETL Pipeline',
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        '--force',
        action='store_true',
        help='Ignore last_run.txt and reprocess the full lookback window from config.'
    )
    parser.add_argument(
        '-v', '--verbose',
        action='store_true',
        help='Enable per-asset DEBUG logging (verbose). Default is summary-only.'
    )
    args = parser.parse_args()

    setup_logging(verbose=args.verbose)
    run_start = datetime.now(timezone.utc)

    log.info("=" * 60)
    log.info("SINTRA Stability Analysis — ETL Pipeline")
    flags = []
    if args.force:   flags.append("--force")
    if args.verbose: flags.append("--verbose")
    flag_str = (" [" + " ".join(flags) + "]") if flags else ""
    log.info(f"Run start: {run_start.strftime('%Y-%m-%d %H:%M:%S UTC')}{flag_str}")
    log.info("=" * 60)

    # Track whether all stages succeeded
    success = False
    config = None

    try:
        # --- CONFIG ---
        config_path = os.path.join(SCRIPT_DIR, 'config.yaml')
        config = load_config(config_path)
        log.info(f"Config loaded. Source: {config['source_type']}")

        # Log effective robustness settings (helps debug timeouts/retries in cron logs)
        src_to = config.get('source_influx_timeout_ms', DEFAULT_SOURCE_INFLUX_TIMEOUT_MS)
        tgt_to = config.get('target_influx_timeout_ms', DEFAULT_TARGET_INFLUX_TIMEOUT_MS)
        retries = config.get('read_max_attempts', DEFAULT_READ_MAX_ATTEMPTS)
        batch_size = config.get('target_influx_write_batch_size',
                                DEFAULT_INFLUX_WRITE_BATCH_SIZE)
        inter_batch = config.get('influx_inter_batch_sleep_ms',
                                 DEFAULT_INFLUX_INTER_BATCH_SLEEP_MS)
        log.info(f"Robustness: source_timeout={src_to}ms target_timeout={tgt_to}ms "
                 f"read_max_attempts={retries} "
                 f"write_batch={batch_size} inter_batch_sleep={inter_batch}ms")

        # If using API source, also log the concurrency settings (Point 2)
        if config.get('source_type') == 'api':
            api_workers = config.get('api_max_workers', DEFAULT_API_MAX_WORKERS)
            api_delay   = config.get('api_request_delay_ms',
                                     DEFAULT_API_REQUEST_DELAY_MS)
            log.info(f"API concurrency: workers={api_workers} "
                     f"delay={api_delay}ms (per-worker)")

        # --- DETERMINE RANGE START ---
        if args.force:
            range_start = None
            log.info(f"Mode: FORCE — using full lookback "
                     f"({config['source_lookback_hours']}h)")
        else:
            last_run = read_last_run()
            if last_run is not None:
                # 30-second overlap to avoid missing points at the boundary
                range_start = last_run - timedelta(seconds=30)
                log.info(f"Mode: incremental — fetching since "
                         f"{range_start.strftime('%Y-%m-%d %H:%M:%S UTC')} "
                         f"(last run: {last_run.strftime('%Y-%m-%d %H:%M:%S UTC')})")
            else:
                range_start = None
                log.info(f"Mode: first run — using full lookback "
                         f"({config['source_lookback_hours']}h)")

        # --- STAGE 0: LAYOUT METADATA + IMAGE CACHE (Phase 5A) ---
        # Refreshes layout floorplan cache and writes layout_metadata
        # measurement. Cheap on most runs (cache hit, no download).
        # Wrapped so any failure here cannot abort the rest of the pipeline.
        log.info("▶ Stage 0: Refreshing layout metadata + image cache...")
        try:
            layouts = fetch_and_cache_layouts(config)
            if layouts:
                write_layout_metadata(layouts, config)
            else:
                log.info("  No layout metadata to write")
        except Exception as e:
            log.error(f"  Stage 0 failed (non-fatal): {type(e).__name__}: {e}")

        # --- STAGE 1: READ RAW DATA ---
        log.info(f"▶ Stage 1: Reading raw data ({config['source_type']})...")
        source = get_source(config)
        # Wrapped in retry to survive transient network blips against remote source.
        raw    = read_raw_with_retry(source, config, range_start)

        if len(raw) == 0:
            log.info("  No new data since last run — nothing to process.")
            log.info("=" * 60)
            log.info(f"Pipeline finished in "
                     f"{(datetime.now(timezone.utc) - run_start).seconds}s — no data.")
            log.info("=" * 60)
            # Update state so next run uses this timestamp as its start
            write_last_run(run_start)
            success = True  # no data is not an error
            return

        log.info(f"  Raw points  : {len(raw)}")
        log.info(f"  Assets      : {raw['asset_id'].nunique()} unique")
        log.info(f"  Devices     : {raw['device_id'].nunique()} unique")
        # Detail only in verbose mode (client point 4)
        log.debug(f"  Asset IDs   : {sorted(raw['asset_id'].unique())}")
        log.debug(f"  Device IDs  : {sorted(raw['device_id'].unique())}")
        layouts = sorted([l for l in raw['layout'].dropna().unique() if l])
        if layouts:
            log.info(f"  Layouts     : {len(layouts)} ({layouts if len(layouts) <= 5 else str(layouts[:5]) + '...'})")
        log.info(f"  Time range  : {raw['timestamp'].min()} → {raw['timestamp'].max()}")

        # --- STAGE 1b: ZONE ENRICHMENT ---
        log.info("▶ Stage 1b: Fetching zone data from Tile38...")
        # Always fetch at least last N hours of zone events, regardless of
        # raw data window. Zone enter/exit events are sparse — incremental
        # 5-min windows usually contain none. 24h lookback ensures we see
        # recent zone activity for current positions. (Fix May 2, 2026.)
        zone_lookback_h = int(config.get('zone_event_lookback_hours', 168))
        time_to   = run_start
        time_from = run_start - timedelta(hours=zone_lookback_h)
        zone_events = fetch_zone_events(config, time_from, time_to)
        if zone_events:
            raw = assign_zone_ids(raw, zone_events)
        else:
            log.info("  No zone events in this time range")

        # --- STAGE 2: DELTAS ---
        log.info("▶ Stage 2: Converting cm→mm & computing deltas...")
        with_deltas = convert_and_compute_deltas(raw, config)

        # --- STAGE 3: 1-MIN AGGREGATION ---
        log.info("▶ Stage 3: Aggregating → asset_stability_1m...")
        asset_1m = (aggregate_1min_windows(with_deltas, config)
                    .sort_values(['layout', 'asset_id', 'timestamp_bucket'])
                    .reset_index(drop=True))
        log.info(f"  {len(asset_1m)} windows")

        # --- STAGE 4: DEVICE 5-MIN ---
        log.info("▶ Stage 4: Aggregating → device_quality_5m...")
        device_5m = aggregate_device_5m(asset_1m, config)
        log.info(f"  {len(device_5m)} windows")

        # --- STAGE 5: ZONE 5-MIN ---
        log.info("▶ Stage 5: Aggregating → zone_stability_5m...")
        zone_5m = aggregate_zone_5m(asset_1m, config)
        log.info(f"  {len(zone_5m)} windows")

        # --- STAGE 6: WRITE ---
        log.info("▶ Stage 6: Writing to InfluxDB...")
        write_results = write_to_influxdb(asset_1m, device_5m, zone_5m, config)

        # --- STAGE 7: ASSET CURRENT STATE (Phase 5A) ---
        log.info("▶ Stage 7: Computing asset_current_state...")
        # Current state needs ALL recently-tracked assets, not just incremental.
        # Re-fetch full lookback window for this stage only — also wrapped in retry.
        log.info("  Fetching latest-per-asset for current state (lean read)...")
        raw_full = lean_current_state_read(config)
        if raw_full is None:
            log.info("  Lean read unavailable; falling back to full lookback...")
            raw_full = read_raw_with_retry(source, config, range_start=None)

        # Client point 1: batch-fetch historical stability ONCE before the loop.
        log.info("  Pre-fetching historical stability (batched)...")
        historical_stability = fetch_historical_stability_batch(config)

        if len(raw_full) > 0:
            if zone_events:
                raw_full = assign_zone_ids(raw_full, zone_events)
            current_state = compute_asset_current_state(
                raw_full, asset_1m, config, run_start,
                historical_stability=historical_stability,
            )
        else:
            current_state = compute_asset_current_state(
                raw, asset_1m, config, run_start,
                historical_stability=historical_stability,
            )
        # MIA carry-forward (Karsten 18-Jun): keep previously-seen assets
        # that dropped out of the source window on the snapshot as LOST.
        current_state = merge_carry_forward(current_state, config, run_start)
        log.info("▶ Stage 7b: Writing asset_current_state...")
        write_asset_current_state(current_state, config)

        # --- SUMMARY ---
        elapsed = (datetime.now(timezone.utc) - run_start).seconds
        log.info("=" * 60)
        log.info("SUMMARY")
        log.info("=" * 60)
        log.info(f"  asset_stability_1m  : {len(asset_1m)} windows")
        log.info(f"  device_quality_5m   : {len(device_5m)} windows")
        log.info(f"  zone_stability_5m   : {len(zone_5m)} windows")
        log.info(f"  asset_current_state : {len(current_state)} assets")

        # Stage 6 partial-success summary
        if write_results:
            failed_writes = [k for k, v in write_results.items() if not v]
            if failed_writes:
                log.warning(f"  Stage 6 PARTIAL SUCCESS — failed: {failed_writes}")
            else:
                log.info("  Stage 6 OK — all measurements written")

        log.info("  Classification breakdown:")
        for cls in ['GREEN', 'YELLOW', 'RED', 'UNKNOWN']:
            n   = (asset_1m['stability_class'] == cls).sum()
            pct = n / len(asset_1m) * 100 if len(asset_1m) > 0 else 0
            log.info(f"    {cls:<8}: {n:4d}  ({pct:.1f}%)")

        # --- Per-asset table — moved to DEBUG (client point 4) ---
        # In production with many assets this floods the log. Aggregates
        # above + top-problematic in compute_asset_current_state already
        # cover the operationally useful info at INFO level.
        if log.isEnabledFor(logging.DEBUG):
            log.debug(f"  Per-asset results:")
            hdr = (f"  {'Layout':<18} {'Asset':<10} {'Device':<20} {'Zone':<14} "
                   f"{'Win':>4} {'G':>4} {'Y':>3} {'R':>3} {'Score':>7} {'Jitter':>8}")
            log.debug(hdr)
            log.debug("  " + "-" * 108)
            for (layout, aid), grp in asset_1m.groupby(['layout', 'asset_id']):
                g      = (grp['stability_class'] == 'GREEN').sum()
                y      = (grp['stability_class'] == 'YELLOW').sum()
                r      = (grp['stability_class'] == 'RED').sum()
                scored = grp[grp['stability_score'].notna()]
                avg_s  = f"{scored['stability_score'].mean():.1f}" if len(scored) > 0 else "N/A"
                avg_j  = f"{scored['jitter_3d'].mean():.1f}mm"    if len(scored) > 0 else "N/A"
                zone_s = (str(grp['zone_id'].dropna().mode().iloc[0])
                          if grp['zone_id'].notna().any() else "—")
                dev    = str(grp['device_id'].iloc[0])
                log.debug(f"  {str(layout):<18} {aid:<10} {dev:<20} {zone_s:<14} "
                          f"{len(grp):>4} {g:>4} {y:>3} {r:>3} {avg_s:>7} {avg_j:>8}")

        # Mark success and update state file
        success = True
        write_last_run(run_start)

        log.info("=" * 60)
        log.info(f"Pipeline complete — SUCCESS ({elapsed}s)")
        log.info("=" * 60)

    except FileNotFoundError as e:
        log.error(f"✗ Config error: {e}")
    except ValueError as e:
        log.error(f"✗ Config validation error: {e}")
    except Exception as e:
        log.error(f"✗ Pipeline failed at an unexpected error: {e}", exc_info=True)
    finally:
        elapsed = (datetime.now(timezone.utc) - run_start).seconds
        # --- Record run duration to InfluxDB for the runtime trend ---
        if config:
            try:
                from influxdb_client import Point, WritePrecision
                from influxdb_client.client.write_api import SYNCHRONOUS
                _rt_client = make_target_influx_client(config)
                _rt_wapi = _rt_client.write_api(write_options=SYNCHRONOUS)
                _rt_point = (Point("etl_run_metrics")
                             .tag("run_type", "force" if args.force else "incremental")
                             .tag("status", "success" if success else "error")
                             .field("run_duration_seconds", float(elapsed))
                             .time(datetime.now(timezone.utc), WritePrecision.S))
                _rt_wapi.write(
                    bucket=config.get("target_influx_bucket", "sintra_stability"),
                    org=config["target_influx_org"],
                    record=_rt_point)
                _rt_client.close()
                log.info(f"Recorded run metric: {elapsed}s (" + ("force" if args.force else "incremental") + ")")
            except Exception as _rt_e:
                log.warning(f"Could not record run metric (non-fatal): {_rt_e}")
        if not success:
            log.error(f"Pipeline finished with ERRORS ({elapsed}s) — check log above.")
            sys.exit(1)


if __name__ == '__main__':
    main()
