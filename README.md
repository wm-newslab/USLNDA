# USLNDA: US Local News Data Archive

## 1. About USLNDA

USLNDA is **the first large-scale, ongoing US local news archive**. In response to the decline of local journalism, the project preserves web content from more than **5,000 US local newspaper, TV, and radio websites across all 50 states**.

- **Web preservation.** The Internet Archive preserves crawled pages and their resources, including HTML, CSS, and JavaScript, in Web ARChive (WARC) format.
- **Nationwide local coverage.** The archive includes local newspaper, TV, and radio websites in all 50 US states.
- **Ongoing collection.** Daily crawls support longitudinal studies of local news.
- **High-fidelity capture.** Browsertrix uses a headless browser to capture dynamic content, including elements rendered by JavaScript.
- **Public access.** The collection-wide capture index and the processed dataset are freely available.
- **Geographic metadata.** The processed dataset includes publisher counties and FIPS codes for county-level analysis.
- **Browsable archive.** Playback URLs in the processed dataset let readers view archived pages through the Internet Archive's Wayback Machine.

To cite, kindly use:
```bibtex
@misc{gangani_alam_nwala_2026uslnda,
  title={USLNDA: US Local News Data Archive},
  author={Ariyarathne, Gangani and Alam, Sawood and Nwala, Alexander C.},
  year={2026}
}
```

<img src="img/overview.png" alt="Alt Text"/>

---

## 2. Dataset

### 2.1. Access Dataset

| Resource | What it contains | Access |
| --- | --- | --- |
| **Processed USLNDA dataset** | Local news capture records from June, 2025 through November, 2026 | [Browse daily Parquet files](data/) |
| **Internet Archive capture index** | Collection-wide capture metadata | [Download compressed CDX](https://archive.org/download/us-local-news-data/us-local-news-data.cdx.gz) or [download Parquet](https://archive.org/download/us-local-news-data/us-local-news-data.parquet) |

#### 2.1.1. Processed USLNDA dataset

- **Find a file.** Daily Parquet files are organized by publisher state, publisher county, and UTC capture date.

    ```text
    data/STATE/COUNTY/YYYY/MM/DD.parquet
    ```

- For example, see the [May 15, 2026 file for Cook County, Illinois](data/IL/Cook/2026/05/15.parquet). The capture date records when a page was archived.

**Read a record.** Each row describes one successful HTML capture (HTTP 200) matched to a local news publisher. The files contain capture metadata.

- **Original URL and capture timestamp** identify which page was captured and when.
- **Publisher metadata** includes outlet type, geographic coordinates, state, county, and FIPS code.
- **Wayback Machine playback URL** opens the archived page when available.
- **`is_news_article`** records whether StorySniffer classified the original URL as a news article.

##### Monthly USLNDA statistics

During the June–September 2025 test phase, the crawl initially covered only some states. Coverage expanded to all 50 states in September 2025, when USLNDA adopted a fixed file format.

Counts are grouped by UTC capture month. Each column narrows the previous one, from all crawl records to successful HTML captures (HTTP 200), then to captures matched to a publisher by hostname and state, and finally to captures that StorySniffer classified as articles. Repeated captures of the same URL count separately.

| Month | Total records | Valid HTML resources | Host matches | Valid articles |
| :--- | ---: | ---: | ---: | ---: |
| 2025-06 | 2,046,013 | 176,550 | 70,597 | 39,919 |
| 2025-07 | 21,977,175 | 1,995,052 | 769,186 | 430,293 |
| 2025-08 | 5,785,393 | 717,169 | 247,165 | 129,290 |
| 2025-09 | 11,755,696 | 1,055,558 | 385,684 | 241,801 |
| 2025-10 | 20,118,700 | 1,790,382 | 632,119 | 433,931 |
| 2025-11 | 30,208,679 | 2,966,028 | 973,805 | 693,693 |
| 2025-12 | 38,571,921 | 3,367,204 | 1,244,275 | 831,463 |
| 2026-01 | 34,389,488 | 3,018,561 | 1,121,911 | 744,514 |
| 2026-02 | 27,315,834 | 2,848,201 | 899,963 | 651,959 |
| 2026-03 | 33,703,671 | 3,450,260 | 1,076,437 | 741,481 |
| 2026-04 | 31,308,043 | 3,655,977 | 1,007,418 | 709,172 |
| 2026-05 | 37,790,563 | 3,562,010 | 1,239,651 | 808,204 |
| 2026-06 | 33,025,967 | 3,231,365 | 1,023,971 | 678,725 |
| 2026-07 | 34,306,444 | 3,291,676 | 1,043,517 | 695,347 |
| 2026-08 | 24,213,239 | 2,779,979 | 723,945 | 534,612 |
| 2026-09 | 21,543,698 | 2,047,995 | 576,190 | 420,325 |
| 2026-10 | 28,189,187 | 2,911,700 | 780,882 | 568,240 |
| 2026-11 | 25,858,306 | 3,025,508 | 868,314 | 599,847 |
| **Total** | **462,108,017** | **45,891,175** | **14,685,030** | **9,952,816** |

##### Article captures by publisher county

![US county map showing article capture counts on a logarithmic scale, with darker reds indicating higher counts](img/us-map.png)

The map groups article captures by the publisher’s county. A story may cover a different location, and repeated captures of the same URL count separately.

#### Internet Archive capture index

The compressed CDX and Parquet downloads contain the same 11 metadata fields and are updated manually. The Internet Archive preserves the underlying WARC files and restricts direct WARC downloads. [Browse the index downloads](https://archive.org/download/us-local-news-data) · [View the collection description](https://archive.org/details/us-local-news-data) · [Read the CDX field reference](https://archive.org/web/researcher/cdx_file_format.php)

### 2.2. USLNDA workflow 

The USLNDA pipeline has two phases.
- **Build Phase** (`build/` directory): Daily crawls using Browsertrix, WARC file generation, and upload to Internet Archive
- **Process Phase** (`process/` directory): Process the public capture index to identify local news articles and add publisher metadata.

#### 2.2.1. Daily Crawling (Build Phase)
- Browsertrix-based headless browser crawler discovers and archives web content
- Prioritizes RSS feeds for structured article links; crawls homepages for sites without RSS
- Extracts up to 5 articles per website per day
- Generates WARC files with naming convention: `USLNDA-ST-YYYYMMDD-HHMMSS_ABCD.warc.gz`
  - ST: two-character state abbreviation (e.g., VA)
  - YYYYMMDD-HHMMSS: UTC date/time of crawl
  - ABCD: zero-padded sequence number (file rollover at 10GB limit)

#### 2.2.2. Upload and Preservation
- Parallel WARC upload to Internet Archive collection ([us-local-news-data](https://archive.org/details/us-local-news-data))
- MD5 checksum verification and deduplication
- Retry mechanisms for failed uploads (3+ attempts)
- Continuous validation of recent uploads (past 3 days)
- Archived pages can be viewed through Wayback Machine playback URLs.

#### 2.2.3. Processing and Extraction (Process Phase)

Follow [Section 4.1](#41-selecting-local-news-articles) to build the daily Parquet files from the public capture index. The index contains capture metadata. Researchers with separate access to WARC files can also extract page titles and text using the [WARC processing scripts](#43-process-scripts).

---

## 3. Installation & Requirements

For index processing alone, follow [Section 4.1](#41-selecting-local-news-articles). The Internet Archive CLI, authentication, and Browsertrix are unnecessary for that workflow.

### 3.1 System Requirements
- Python 3.x
- Internet Archive CLI tool (`ia` command)
- For Browsertrix crawling: Browsertrix installed and accessible
  
### 3.2 Python Dependencies

Install all required packages:
```bash
pip install feedparser requests beautifulsoup4 storysniffer tqdm internetarchive pandas warcio pyarrow
```

### 3.3 Environment Variables
The following environment variables can be used to configure scripts:

**Email Configuration (for notifications):**
- `EMAIL_USER`: Gmail account for sending alerts
- `EMAIL_PASS`: Gmail app-specific password (not regular password)
- `EMAIL_TO`: Recipient email address

**Internet Archive Upload:**
- `BASE_DIR`: Base directory for data collection (default: `/app1/ia-collection`)
- `DAYS_BACK`: Number of days to look back for validation (default: `3`)
- `MAX_WORKERS`: Number of parallel workers (default: `8`)

### 3.4 Internet Archive Authentication
Set up Internet Archive credentials:
```bash
ia configure
```
This will prompt for your Internet Archive username and password.

---

## 4. Implementation

### 4.1. Selecting Local News Articles

#### Download the capture index

From the repository root, download the consolidated Parquet index from the [Internet Archive download directory](https://archive.org/download/us-local-news-data). The underlying WARC files are not publicly available for download.

```bash
curl --fail --location --continue-at - --output us-local-news-data.parquet \
  https://archive.org/download/us-local-news-data/us-local-news-data.parquet
```

Alternatively, download the [compressed CDX index](https://archive.org/download/us-local-news-data/us-local-news-data.cdx.gz) and pass `--input us-local-news-data.cdx.gz` below. The script reads it directly. You only need one format.

#### Publisher mapping and dependencies

The repository includes the [full publisher mapping CSV](process/publisher_mapping.csv) used by [the index processor](process/process_uslnda_index.py). Its 27,382 rows cover all 50 states and Washington, DC. A publisher may have multiple rows for original URLs and redirects.

The processor matches captures using `state_code` and the hostname from `website`. It reads `source`, `county`, `fips`, `city-county-long`, and `city-county-lat` to add publisher metadata. The CSV preserves the original FIPS values, including entries such as `2013.0`. For joins with five-digit county codes, remove the trailing `.0` and pad numeric codes with leading zeros (for example, `02013`).

Install the dependencies on Linux using the StorySniffer version recorded in the repository dataset.

```bash
python3 -m pip install pyarrow storysniffer==1.0.7
```

#### Process the index

Run the following command from the repository root using the included mapping. Choose a fresh output directory because the script refuses to overwrite existing daily files.

```bash
python3 process/process_uslnda_index.py \
  --input us-local-news-data.parquet \
  --site-csv process/publisher_mapping.csv \
  --output-dir processed
```

For a trial run, add `--max-rows 100000` and use `--output-dir processed-sample`. The limit applies to input records, so a small sample may contain no matching captures. The default batch size is 50,000 records. Adjust it with `--batch-size`.

The script implements the four steps in Section 4.1 of the paper, *Selecting Local News Articles*.

1. **Valid HTML filtering.** Keep captures with MIME type `text/html` and HTTP status `200`.
2. **Domain matching.** Match the state in the WARC filename and the hostname of the original URL to the publisher CSV. The script lowercases hostnames and removes a leading `www.`, preserving other subdomains.
3. **Metadata enrichment.** Add the publisher’s website, source type, state, county, FIPS code, longitude, and latitude. Build a Wayback Machine playback URL from the UTC capture timestamp and original URL.
4. **Article identification.** StorySniffer classifies each retained URL and writes a Boolean `is_news_article` flag. Both classifications remain in the output. Filter for `is_news_article = true` to select likely article captures.

#### Inspect the results

Daily files follow `processed/STATE/COUNTY/YYYY/MM/DD.parquet`, using the publisher’s location and UTC capture date. Repeated captures of a URL remain separate. The processor writes `longitude`, `latitude`, and `is_news_article` directly, so no separate annotation or renaming step is needed.

Each run writes `summary.json` and `monthly.csv` under `processed/_stats/<run-id>/`. To compare with the [monthly statistics](#monthly-uslnda-statistics), use `entries`, `successful_html_entries`, `host_matches`, and `valid_articles`, respectively. The `saved_candidates` count excludes matches with invalid timestamps, WARC locations, or publisher metadata. Counts can change with the index snapshot and publisher mapping.

### 4.2. Build Scripts

#### 4.2.1. `browsertrix-crawler.py`

`browsertrix-crawler.py` is the primary crawling component of the USLNDA pipeline.  
It performs continuous large-scale crawling of local news websites and generates high-fidelity WARC archives suitable for long-term preservation and downstream processing.

<details>
<summary><strong>Features</strong></summary>

- RSS feed parsing and URL extraction
- Homepage crawling for sites without RSS feeds
- Story detection using StorySniffer
- Concurrent crawling with progress tracking
- High-fidelity Browsertrix rendering
- WARC generation for preservation
- Email alerts for completion and failures
- Rotating log files
- Configurable time limits and worker processes
- Kubernetes/HPC friendly execution

</details>

<details>
<summary><strong>Parameters</strong></summary>

| Parameter | Description |
|---|---|
| `--input` | Path to publication JSON input file (default: `data.json`) |
| `--sleep` | Time between crawl iterations in seconds (default: `3600`) |
| `--max_articles` | Maximum articles to crawl per publication (default: `5`) |
| `--log` | Log file path (default: `/app1/ia-collection/news_scraper.log`) |
| `--log_level` | Logging level (default: `INFO`) |
| `--mediatype` | Internet Archive media type (default: `web`) |
| `--collection` | Internet Archive collection name (default: `us-local-news-data`) |
| `--item_identifier` | Prefix for Internet Archive item identifiers (default: `USLNDA`) |
| `--time_limit` | Time limit for archiving subprocess |
| `--time_per_url` | Timeout per article URL in seconds (default: `120`) |
| `--collection_directory` | Directory for storing WARC files (default: `/app1/ia-collection`) |
| `--tmp_directory` | Temporary working directory (default: `/app1`) |
| `--delete_warc` | Delete WARC files after upload (default: `True`) |
| `--start` | Starting state index for processing (default: `0`) |
| `--end` | Ending state index (exclusive) |
| `--once_per_day` | Run crawler once daily for all states (default: `True`) |
| `--workers` | Parallel crawling workers (default: `5`) |
| `--rolloverSize` | WARC rollover size in bytes (default: `10000000000`) |
| `--hung_threshold` | Seconds without logs before forced exit/alert (default: `7200`) |

</details>

<details>
<summary><strong>Example Usage</strong></summary>

```bash
python build/browsertrix-crawler.py \
    --input publications.json \
    --workers 8 \
    --max_articles 10 \
    --log crawler.log
```

</details>


#### 4.2.2. `upload_validator.py`

`upload_validator.py` performs post-upload validation for archived WARC files stored on the Internet Archive. It continuously checks recently uploaded files, verifies integrity using MD5 checksums, identifies missing uploads, and automatically retries failed uploads when necessary.

<details>
<summary><strong>Features</strong></summary>

- MD5 checksum validation
- Detection of missing or incomplete uploads
- Parallel upload validation
- Automatic retry handling
- Exponential backoff retry logic
- Email notifications for failures
- Continuous daily validation workflow
- Sleeps until next midnight after completion

</details>

<details>
<summary><strong>Configuration (Environment Variables)</strong></summary>

| Variable | Description |
|---|---|
| `EMAIL_USER` | Gmail account used for sending alerts |
| `EMAIL_PASS` | Gmail app password |
| `EMAIL_TO` | Recipient email address for notifications |
| `BASE_DIR` | Base directory for WARC collection data (default: `/app1/ia-collection`) |
| `DAYS_BACK` | Number of previous days to validate (default: `3`) |
| `MAX_WORKERS` | Number of parallel validation/upload workers (default: `8`) |

</details>

<details>
<summary><strong>Retry Behavior</strong></summary>

- Maximum retry attempts: `3`
- Delay between retries: `5 minutes`
- Automatic exponential backoff for repeated failures

</details>

<details>
<summary><strong>Example Usage</strong></summary>

```bash
export EMAIL_USER="your-email@gmail.com"
export EMAIL_PASS="your-app-password"
export EMAIL_TO="recipient@example.com"
export BASE_DIR="/path/to/ia-collection"

python build/upload_validator.py
```

</details>
  
#### 4.2.3. `uploader.py`

`uploader.py` uploads WARC files to the Internet Archive using parallel worker processes. It supports retry handling, optional SSD staging, upload cleanup, and logging for large-scale archival workflows.

<details>
<summary><strong>Parameters</strong></summary>

| Parameter | Description |
|---|---|
| `--collection` | Internet Archive collection name (default: `us-local-news-data`) |
| `--collection_directory` | Directory containing dated collection folders (default: `/app1/ia-collection`) |
| `--uploader` | Uploader identity |
| `--mediatype` | Media type for Internet Archive upload (default: `web`) |
| `--delete_uploaded_warc` | Delete WARC file after successful upload |
| `--max_workers` | Number of parallel worker processes (default: `10`) |
| `--log` | Path to log file (default: `/app1/news_scraper.log`) |
| `--log_level` | Logging level (default: `INFO`) |
| `--max_retries` | Maximum retries per file (default: `6`) |
| `--backoff_base` | Base sleep time for exponential backoff (default: `2.0`) |
| `--stage_to_local` | Copy files to local SSD before upload |
| `--local_stage_path` | Local SSD staging directory (default: `/tmp/ia_staging`) |
| `--prefix` | Prefix for dated folder names (default: `USLNDA`) |

</details>

<details>
<summary><strong>Example Usage</strong></summary>

```bash
python build/uploader.py \
    --max_workers 16 \
    --stage_to_local \
    --local_stage_path /ssd/staging \
    --collection us-local-news-data
```

</details>

---

### 4.3. Process Scripts

#### 4.3.1. `download_uslnda.py`

`download_uslnda.py` downloads archived USLNDA WARC files from the Internet Archive into a local storage directory for downstream processing and analysis. It supports retry handling, progress logging, configurable worker pools, and optional forced redownloads.

<details>
<summary><strong>Features</strong></summary>

- Downloads only missing files
- Parallel downloading with configurable workers
- Retry handling for failed downloads
- Progress logging
- Configurable identifier ranges
- Optional force redownload
- Scalable for HPC/distributed environments

</details>

<details>
<summary><strong>Parameters</strong></summary>

| Parameter | Description |
|---|---|
| `--year` | Target year in `YYYY` format |
| `--month` | Target month in `MM` format |
| `--download_root` | Root directory for downloaded files |
| `--ia_bin` | Path to Internet Archive CLI binary (default: `ia`) |
| `--workers` | Number of parallel download workers (default: `4`) |
| `--retries` | Retry attempts for failed downloads (default: `3`) |
| `--retry_sleep` | Sleep duration between retries in seconds (default: `5`) |
| `--progress_log_root` | Directory for progress logs (default: `download_logs`) |
| `--start_identifier` | Starting identifier for download range |
| `--end_identifier` | Ending identifier for download range |
| `--max_identifiers` | Maximum identifiers to process |
| `--force` | Redownload files even if already present locally |

</details>

<details>
<summary><strong>Example Usage</strong></summary>

```bash
python process/download_uslnda.py \
    --year 2023 \
    --month 01 \
    --download_root /data/downloads \
    --workers 8 \
    --start_identifier uslnda-001 \
    --end_identifier uslnda-050
```

</details>
  
#### 4.3.2. `process_uslnda.py`

`process_uslnda.py` is the primary data extraction and processing component of the USLNDA pipeline. It reads downloaded WARC files, filters valid HTML news content, identifies likely news articles using heuristics and StorySniffer, extracts article text and metadata, and generates structured Parquet datasets partitioned by geographic and temporal attributes.

</details>


<details>
<summary><strong>Features</strong></summary>

- WARC record filtering (`response` records only)
- HTML content filtering
- Local news domain matching
- Article identification using StorySniffer and heuristics
- HTML parsing for title and content extraction
- Geographic enrichment with county/state/FIPS metadata
- Parquet output partitioned by state, county, and date
- Summary CSV generation
- Parallel processing using `ProcessPoolExecutor`
- Scalable processing for large WARC collections

</details>

<details>
<summary><strong>Parameters</strong></summary>

| Parameter | Description |
|---|---|
| `--year` | Target year in `YYYY` format |
| `--month` | Target month in `MM` format |
| `--site_csv` | CSV file containing publication/site metadata |
| `--download_root` | Root directory containing downloaded WARC files (default: `warc_cache`) |
| `--output_root` | Output directory for Parquet datasets (default: `article_parquet`) |
| `--summary_csv` | Output path for summary statistics CSV (default: `results/month_summary.csv`) |
| `--buffer_limit` | Buffer size for batch processing (default: `200`) |
| `--report_every_records` | Progress reporting interval for processed records (default: `2500`) |
| `--report_every_html` | Progress reporting interval for HTML pages (default: `500`) |
| `--workers` | Number of parallel WARC workers per identifier (default: `4`) |
| `--start_identifier` | Starting identifier for processing range |
| `--end_identifier` | Ending identifier for processing range |
| `--max_identifiers` | Maximum identifiers to process |

</details>

<details>
<summary><strong>Example Usage</strong></summary>

```bash
python process/process_uslnda.py \
    --year 2023 \
    --month 01 \
    --site_csv sites.csv \
    --download_root /data/downloads \
    --output_root /data/output \
    --workers 8
```

</details>

---

## 5. Use Cases

<details>
<summary>1. Analyzing News Deserts and Coverage Gaps</summary>

USLNDA enables researchers to identify regions with limited local news coverage and measure disparities in news production across counties. Its longitudinal structure supports tracking the emergence, persistence, and evolution of news deserts over time.

</details>

<details>
<summary>2. Dynamics of Local News Production</summary>

The dataset supports analysis of temporal patterns in local journalism by capturing daily snapshots of news activity across thousands of outlets. Researchers can study how local media responds to elections, disasters, public health crises, and other major events.

</details>

<details>
<summary>3. Studying Regional Differences in Local News</summary>

USLNDA allows comparative analysis of how similar events are covered across different geographic regions. Researchers can investigate regional framing differences, local biases, and variations in information dissemination across communities.

</details>

<details>
<summary>4. Studying the Structure of News Content</summary>

Because USLNDA preserves full web content in WARC format, researchers can analyze webpage structure, embedded media, advertisements, and layout elements. This supports studies on how presentation and design practices influence audience engagement and perception.

</details>

<details>
<summary>5. General Applications Beyond Journalism</summary>

USLNDA supports broader research applications in natural language processing, information retrieval, web archiving, and computational social science. The combination of raw WARC files and structured article datasets provides a valuable resource for developing and evaluating new methods.

</details>

## Authors

- **Gangani Ariyarathne** - William & Mary (gchewababarand@wm.edu)
- **Sawood Alam** - Internet Archive (sawood@archive.org)
- **Alexander C. Nwala** - William & Mary (acnwala@wm.edu)

