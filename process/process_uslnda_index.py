#!/usr/bin/env python3
"""Build daily USLNDA Parquet files from a Parquet or gzip CDX capture index.

Install on Linux with python3 -m pip install pyarrow storysniffer==1.0.7
Example from the repository root:
    python3 process/process_uslnda_index.py --input us-local-news-data.parquet \
        --site-csv process/publisher_mapping.csv --output-dir processed

The publisher CSV must include state_code, source, website, city-county-long,
city-county-lat, fips and county. Both article and non-article captures are
retained. StorySniffer uses only the original URL. Monthly and overall counts
are written under OUTPUT_DIR/_stats. Use a fresh output directory for each run.
"""
import argparse
from collections import Counter, defaultdict
import csv
import fcntl
import os
import tempfile
from datetime import datetime
import gzip
from itertools import islice
import json
from pathlib import Path
import re
import math
from functools import lru_cache
from importlib.metadata import version
from urllib.parse import urlsplit
import pyarrow as pa
import pyarrow.parquet as pq

from storysniffer import StorySniffer

CDX_FIELDS = dict(zip('N b a m s k r M S V g'.split(),
    'urlkey timestamp original mimetype statuscode digest redirect robotflags length offset filename'.split()))
INDEX_SCHEMA = pa.schema([
    ('urlkey', pa.string()), ('timestamp', pa.timestamp('us')),
    ('original', pa.string()), ('mimetype', pa.string()), ('statuscode', pa.int32()),
    ('digest', pa.string()), ('redirect', pa.string()), ('robotflags', pa.string()),
    ('length', pa.int64()), ('offset', pa.int64()), ('filename', pa.string()),
])
META_NAMES = ['state_code', 'source', 'website', 'city-county-long', 'city-county-lat', 'fips', 'county']
OUTPUT_SCHEMA = pa.schema([
    ('urlkey', pa.string()), ('timestamp', pa.timestamp('us')),
    ('original', pa.string()), ('source', pa.string()), ('website', pa.string()),
    ('longitude', pa.float64()), ('latitude', pa.float64()),
    ('fips', pa.string()), ('state_code', pa.string()), ('county', pa.string()),
    ('identifier_date', pa.string()), ('filename', pa.string()), ('playbackurl', pa.string()),
    pa.field('is_news_article', pa.bool_(), nullable=False),
], metadata={b'storysniffer_url_model_version': version('storysniffer').encode()})
STATE_RE = re.compile(r'^USLNDA-([A-Z]{2})-')
IDENTIFIER_RE = re.compile(r'(?:^|/)USLNDA-(\d{8})(?:/|$)')
COUNT_FIELDS = ['entries', 'html_entries', 'successful_html_entries', 'host_matches',
                'saved_candidates', 'valid_articles', 'skipped_unknown_state', 'skipped_unmapped_host',
                'skipped_invalid_timestamp_or_location', 'skipped_invalid_metadata']


def county_partition(value):
    result = re.sub(r"[^A-Za-z0-9._-]+", "_", (value or "").strip().replace("/", "_")).strip("_")
    if result in ("", ".", ".."):
        raise ValueError("Invalid partition component" if value else "Missing county")
    return result


def coordinate(value):
    if value in (None, "", "-"):
        return None
    result = float(value)
    if not math.isfinite(result):
        raise ValueError("Nonfinite coordinate")
    return result


def validate_metadata(county, longitude, latitude):
    county_path = county_partition(county)
    longitude = coordinate(longitude)
    latitude = coordinate(latitude)
    if longitude is not None and not -180 <= longitude <= 180:
        raise ValueError("Invalid longitude")
    if latitude is not None and not -90 <= latitude <= 90:
        raise ValueError("Invalid latitude")
    return county_path, longitude, latitude


def usable_metadata(county, longitude, latitude):
    try:
        validate_metadata(county, longitude, latitude)
    except (ValueError, TypeError, OverflowError):
        return False
    return True


def parse_timestamp(value):
    if isinstance(value, datetime):
        # Index timestamps represent UTC capture time.
        if value.tzinfo is not None:
            from datetime import timezone
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return value
    if isinstance(value, str):
        return datetime.strptime(value, '%Y%m%d%H%M%S')
    raise ValueError('Missing or invalid timestamp')


def hostname(value):
    value = (value or '').strip()
    try:
        host = (urlsplit(value if '://' in value else '//' + value).hostname or '').lower()
    except ValueError:
        return ''
    return host[4:] if host.startswith('www.') else host

def load_mapping(path, *, historical_last_row_wins=False):
    mapping = {}
    duplicates = 0
    usable_keys = set()
    with open(path, newline='', encoding='utf-8-sig') as handle:
        reader = csv.DictReader(handle)
        missing = set(META_NAMES) - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f'Mapping CSV missing columns: {sorted(missing)}')
        for row in reader:
            meta = {key: (row[key] or '').strip() or None for key in META_NAMES}
            state = (meta['state_code'] or '').upper()
            host = hostname(meta['website'])
            if not state or not host:
                continue
            meta['state_code'] = state
            key = (state, host)
            duplicates += key in mapping
            usable = usable_metadata(meta['county'], meta['city-county-long'], meta['city-county-lat'])
            if not historical_last_row_wins and key in usable_keys and not usable:
                continue
            if usable:
                usable_keys.add(key)
            mapping[key] = meta
    if not mapping:
        raise ValueError('No usable site mappings found')
    return mapping, duplicates

def batches(path, batch_size, max_rows):
    remaining = max_rows
    if path.name.endswith('.parquet'):
        with pq.ParquetFile(path) as source:
            missing = set(INDEX_SCHEMA.names) - set(source.schema_arrow.names)
            if missing:
                raise ValueError(f'Index missing columns: {sorted(missing)}')
            for batch in source.iter_batches(batch_size=batch_size, columns=INDEX_SCHEMA.names):
                if remaining is not None:
                    batch = batch.slice(0, remaining)
                if batch.num_rows:
                    yield batch
                if remaining is not None:
                    remaining -= batch.num_rows
                    if remaining <= 0:
                        break
    else:
        with gzip.open(path, 'rt', encoding='utf-8') as handle:
            header = handle.readline().split()
            if not header or header[0] != 'CDX':
                raise ValueError('Expected classic CDX header')
            columns = [CDX_FIELDS.get(k, k) for k in header[1:]]
            if set(INDEX_SCHEMA.names) - set(columns):
                raise ValueError('CDX header missing required index fields')
            lines = (line for line in handle if line.strip())
            while remaining is None or remaining > 0:
                size = batch_size if remaining is None else min(batch_size, remaining)
                records = []
                for line in islice(lines, size):
                    values = line.split()
                    if len(values) != len(columns):
                        raise ValueError('Malformed CDX record: wrong field count')
                    records.append(dict(zip(columns, values)))
                if not records:
                    break
                yield pa.RecordBatch.from_pylist(records)
                if remaining is not None:
                    remaining -= len(records)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input', type=Path, required=True, help='Parquet or compressed CDX index')
    parser.add_argument('--site-csv', type=Path, required=True, help='Publisher mapping CSV')
    parser.add_argument('--output-dir', type=Path, required=True,
                        help='Daily files under STATE/COUNTY/YYYY/MM/DD.parquet; existing files refused')
    parser.add_argument('--batch-size', type=int, default=50000)
    parser.add_argument('--max-rows', type=int, help='Limit input rows scanned for a smoke test')
    args = parser.parse_args()
    if args.batch_size < 1 or (args.max_rows is not None and args.max_rows < 1):
        parser.error('--batch-size and --max-rows must be positive')
    if not args.input.is_file():
        parser.error(f'Input does not exist: {args.input}')
    if not (args.input.name.endswith('.parquet') or args.input.name.endswith('.gz')):
        parser.error('Input must be a Parquet file or gzip-compressed classic CDX')
    if not args.site_csv.is_file():
        parser.error(f'Mapping CSV does not exist: {args.site_csv}')
    mapping, duplicates = load_mapping(args.site_csv)
    sniffer = StorySniffer()

    @lru_cache(maxsize=131_072)
    def is_article(url):
        return bool(sniffer.guess(url))


    args.output_dir.mkdir(parents=True, exist_ok=True)
    # One writer per output tree; avoid overlapping jobs replacing the same days.
    lock = open(args.output_dir / '.process.lock', 'a')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    run_id = datetime.utcnow().strftime('%Y%m%dT%H%M%S') + f'_{os.getpid()}'
    stats_dir = args.output_dir / '_stats' / run_id
    stats_dir.mkdir(parents=True, exist_ok=False)
    counts = Counter({key: 0 for key in COUNT_FIELDS})
    monthly = defaultdict(lambda: Counter({key: 0 for key in COUNT_FIELDS}))
    summary = {
        'input': str(args.input.resolve()), 'site_csv': str(args.site_csv.resolve()),
        'output_dir': str(args.output_dir.resolve()),
        'mapping_keys': len(mapping), 'duplicate_mapping_rows': duplicates,
        'mapping_duplicate_policy': 'Prefer valid metadata; last row wins within equal validity',
        'max_rows': args.max_rows, 'status': 'running', 'files_written': 0,
        'partition_date': 'UTC capture timestamp; not publication date',
        'identifier_date': 'USLNDA-YYYYMMDD parent directory in filename; null if absent',
        'article_detection': 'StorySniffer prediction from original URL',
        'host_matches_definition': 'HTTP 200 text/html captures matching (WARC state, normalized URL hostname)',
        'storysniffer_version': version('storysniffer'),
    }

    def bump(month, key):
        counts[key] += 1
        monthly[month][key] += 1

    try:
        # Stage batch-sized parts, then stream them into one file per day.
        # This bounds memory and open files even for unsorted input spanning many counties.
        with tempfile.TemporaryDirectory(prefix='.index-stage-', dir=args.output_dir) as temporary:
            stage = Path(temporary)
            partitions = defaultdict(list)
            for number, batch in enumerate(batches(args.input, args.batch_size, args.max_rows), 1):
                grouped = defaultdict(list)
                for row in batch.to_pylist():
                    try:
                        timestamp = parse_timestamp(row['timestamp'])
                        month = timestamp.strftime('%Y-%m')
                    except (ValueError, TypeError, OverflowError):
                        timestamp, month = None, 'unknown'
                    bump(month, 'entries')
                    if row.get('mimetype') != 'text/html':
                        continue
                    bump(month, 'html_entries')
                    if str(row.get('statuscode')) != '200':
                        continue
                    bump(month, 'successful_html_entries')
                    filename = row.get('filename') or ''
                    state_match = STATE_RE.match(filename.rsplit('/', 1)[-1])
                    if not state_match:
                        bump(month, 'skipped_unknown_state')
                        continue
                    meta = mapping.get((state_match.group(1), hostname(row.get('original'))))
                    if meta is None:
                        bump(month, 'skipped_unmapped_host')
                        continue
                    bump(month, 'host_matches')
                    try:
                        if timestamp is None or int(row['offset']) < 0 or int(row['length']) <= 0:
                            raise ValueError('Invalid timestamp or WARC location')
                    except (ValueError, TypeError, OverflowError):
                        bump(month, 'skipped_invalid_timestamp_or_location')
                        continue
                    try:
                        county_path, longitude, latitude = validate_metadata(
                            meta['county'], meta['city-county-long'], meta['city-county-lat']
                        )
                    except (ValueError, TypeError, OverflowError):
                        bump(month, 'skipped_invalid_metadata')
                        continue
                    identifier = IDENTIFIER_RE.search(filename)
                    article = is_article(row['original'])
                    record = dict(urlkey=row['urlkey'], original=row['original'], filename=filename,
                                  source=meta['source'], website=meta['website'], fips=meta['fips'],
                                  state_code=meta['state_code'], county=meta['county'],
                                  longitude=longitude, latitude=latitude,
                                  is_news_article=article, timestamp=timestamp,
                                  identifier_date=identifier.group(1) if identifier else None,
                                  playbackurl=f"https://web.archive.org/web/{timestamp:%Y%m%d%H%M%S}/{row['original']}")
                    if article:
                        bump(month, 'valid_articles')
                    relative = Path(meta['state_code']) / county_path / timestamp.strftime('%Y/%m/%d.parquet')
                    grouped[relative].append(record)
                    bump(month, 'saved_candidates')
                for part_number, (relative, records) in enumerate(grouped.items()):
                    part = stage / f'{number}-{part_number}.parquet'
                    pq.write_table(pa.Table.from_pylist(records, schema=OUTPUT_SCHEMA), part, compression='snappy')
                    partitions[relative].append(part)
                if number == 1 or number % 20 == 0:
                    print(f"scanned={counts['entries']:,} html={counts['html_entries']:,} host_matches={counts['host_matches']:,} saved={counts['saved_candidates']:,}", flush=True)
            # Check all destinations before publishing any daily files.
            for relative in partitions:
                if (args.output_dir / relative).exists():
                    raise FileExistsError(f'Refusing to overwrite {args.output_dir / relative}; use a separate output directory')
            for relative, parts in sorted(partitions.items()):
                destination = args.output_dir / relative
                destination.parent.mkdir(parents=True, exist_ok=True)
                combined = stage / 'combined.parquet'
                with pq.ParquetWriter(combined, OUTPUT_SCHEMA, compression='snappy') as writer:
                    for part in parts:
                        with pq.ParquetFile(part) as source:
                            for batch in source.iter_batches(batch_size=args.batch_size):
                                writer.write_batch(batch)
                        part.unlink()
                os.replace(combined, destination)
                summary['files_written'] += 1
        summary['status'] = 'complete'
    except BaseException as exc:
        summary['status'] = 'failed'
        summary['error'] = f'{type(exc).__name__}: {exc}'
        raise
    finally:
        summary['counts'] = dict(counts)
        summary['valid_articles'] = counts['valid_articles']
        summary['monthly'] = {month: dict(values) for month, values in sorted(monthly.items())}
        (stats_dir / 'summary.json').write_text(json.dumps(summary, indent=2) + '\n')
        with open(stats_dir / 'monthly.csv', 'w', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=['month'] + COUNT_FIELDS)
            writer.writeheader()
            for month, values in sorted(monthly.items()):
                writer.writerow(dict(values, month=month))
        lock.close()
    print(f'Statistics: {stats_dir}')
    print(json.dumps(summary, indent=2))


if __name__ == '__main__':
    main()
