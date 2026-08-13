import json
import boto3
import os
import time
import urllib.request
import urllib.parse
from datetime import datetime, timezone

firehose = boto3.client('firehose')
dynamodb = boto3.resource('dynamodb')

BASE_URL = 'https://api.crossref.org/works'


def fetch_page(rows, cursor, mailto, query=None):
    """Fetch ONE cursor page from Crossref.

    Cursor paging: pass cursor='*' to start a scan; each response returns a
    'next-cursor' to feed back on the following call. The query params must
    stay identical across pages for the cursor to remain valid.

    Returns (items, next_cursor).
    """
    params = {'rows': rows, 'cursor': cursor}
    if mailto:
        params['mailto'] = mailto
    if query:
        params['query'] = query

    url = f"{BASE_URL}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(
        url,
        headers={'User-Agent': f'ADE-AE1-pipeline/1.0 (mailto:{mailto})'}
    )
    with urllib.request.urlopen(req, timeout=25) as resp:
        payload = json.loads(resp.read().decode('utf-8'))

    msg = payload.get('message', {})
    return msg.get('items', []), msg.get('next-cursor')


def send_to_firehose(stream_name, items):
    """Push a list of work dicts to Firehose in batches of <=500 records."""
    records = [{'Data': json.dumps(item) + '\n'} for item in items]
    failed = 0
    for i in range(0, len(records), 500):
        batch = records[i:i + 500]
        resp = firehose.put_record_batch(
            DeliveryStreamName=stream_name, Records=batch
        )
        failed += resp['FailedPutCount']
    return len(records), failed


def lambda_handler(event, context):
    stream_name = os.environ['FIREHOSE_NAME'].strip()
    table = dynamodb.Table(os.environ['METADATA_TABLE'].strip())
    rows = int(os.environ.get('ROWS', '100').strip())              # per page (<=1000)
    target = int(os.environ.get('TARGET_RECORDS', '400').strip())  # total this run
    mailto = os.environ.get('CROSSREF_MAILTO', '').strip()
    query = os.environ.get('CROSSREF_QUERY')  # optional; set for type/year variety

    start = datetime.now(timezone.utc)
    cursor = '*'          # '*' begins a fresh cursor scan
    total_sent = 0
    total_failed = 0
    pages = 0

    # Page through Crossref until we reach the target or run out of results
    while total_sent < target:
        items, next_cursor = fetch_page(rows, cursor, mailto, query)
        if not items:
            break                       # no more results
        sent, failed = send_to_firehose(stream_name, items)
        total_sent += sent
        total_failed += failed
        pages += 1
        if not next_cursor or next_cursor == cursor:
            break                       # cursor exhausted / not advancing
        cursor = next_cursor
        time.sleep(0.2)                 # be polite between page requests

    duration_ms = int((datetime.now(timezone.utc) - start).total_seconds() * 1000)

    # Log run metadata to DynamoDB (traceability deliverable)
    table.put_item(Item={
        'run_id': context.aws_request_id,
        'timestamp': start.isoformat(),
        'source': 'crossref_api',
        'query': query or 'ALL',
        'pages_fetched': pages,
        'records_sent': total_sent,
        'failed_count': total_failed,
        'duration_ms': duration_ms,
        'status': 'SUCCESS' if total_failed == 0 else 'PARTIAL_FAILURE'
    })

    print(f"Query='{query or 'ALL'}' pages={pages} "
          f"records_sent={total_sent} failed={total_failed} "
          f"duration_ms={duration_ms}")

    return {
        'statusCode': 200,
        'records_sent': total_sent,   # top-level so Step Functions Choice can read it
        'pages_fetched': pages,
        'failed_count': total_failed,
        'body': json.dumps({
            'records_sent': total_sent,
            'pages_fetched': pages,
            'failed_count': total_failed
        })
    }