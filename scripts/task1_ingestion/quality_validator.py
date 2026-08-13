import json
import os
import boto3

athena = boto3.client('athena')

# --- config via env vars ---
DATABASE = os.environ['GLUE_DATABASE']                 
OUTPUT = os.environ['ATHENA_OUTPUT']                   
MIN_COLLISIONS = int(os.environ.get('MIN_COLLISIONS', '1000'))
MIN_CROSSREF = int(os.environ.get('MIN_CROSSREF', '20'))
# max share of collision rows allowed to be missing a parsed date
MAX_NULL_DATE_PCT = float(os.environ.get('MAX_NULL_DATE_PCT', '5.0'))


def run_query(sql):
    """Run one Athena query synchronously and return the first data row's columns."""
    qid = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={'Database': DATABASE},
        ResultConfiguration={'OutputLocation': OUTPUT}
    )['QueryExecutionId']

    # poll to completion 
    athena.get_waiter('query_complete') if False else None
    import time
    while True:
        state = athena.get_query_execution(QueryExecutionId=qid)['QueryExecution']['Status']['State']
        if state in ('SUCCEEDED', 'FAILED', 'CANCELLED'):
            break
        time.sleep(1)
    if state != 'SUCCEEDED':
        raise RuntimeError(f'Athena query {state}: {sql[:60]}')

    rows = athena.get_query_results(QueryExecutionId=qid)['ResultSet']['Rows']
    # rows[0] is the header
    # rows[1] is the first data row
    return [c.get('VarCharValue') for c in rows[1]['Data']]


def lambda_handler(event, context):
    checks = {}

    # 1) row counts in each cleaned table
    collisions = int(run_query("SELECT COUNT(*) FROM cleaned_batchcollisions")[0])
    crossref = int(run_query("SELECT COUNT(*) FROM cleaned_streamingcrossref")[0])

    # 2) completeness: share of collisions missing a parsed date
    null_dates = int(run_query(
        "SELECT COUNT(*) FROM cleaned_batchcollisions WHERE date_occurred IS NULL")[0])
    null_date_pct = round(100.0 * null_dates / collisions, 2) if collisions else 100.0

    checks['collisions_rows'] = collisions
    checks['crossref_rows'] = crossref
    checks['collisions_null_date_pct'] = null_date_pct

    # 3) apply thresholds
    passed = (
        collisions >= MIN_COLLISIONS and
        crossref >= MIN_CROSSREF and
        null_date_pct <= MAX_NULL_DATE_PCT
    )

    result = {
        'status': 'PASS' if passed else 'FAIL',
        'checks': checks,
        'thresholds': {
            'min_collisions': MIN_COLLISIONS,
            'min_crossref': MIN_CROSSREF,
            'max_null_date_pct': MAX_NULL_DATE_PCT
        }
    }
    print(json.dumps(result))
    return result