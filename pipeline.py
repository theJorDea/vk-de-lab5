import argparse
import csv
import itertools
import json
import os
import sqlite3
import sys
import time
import zlib
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from statistics import median
from threading import Event, Thread
from urllib.parse import urlsplit

import psutil


HERE = Path(__file__).parent
S3 = 's3://hh-lake/vacancies/hh-it-ai.ndjson'
REGIONS = ('Москва', 'Санкт-Петербург', 'Новосибирск')
QUERIES = {'Python developer', 'Python разработчик'}


def s3_client():
    import boto3
    from botocore.config import Config

    return boto3.client('s3', endpoint_url=os.environ['S3_ENDPOINT'], region_name='us-east-1',
                        config=Config(s3={'addressing_style': 'path'}))


def s3_location(uri):
    path = urlsplit(uri)
    return {'Bucket': path.netloc, 'Key': path.path.lstrip('/')}


def chunks(source, block_size=65536, batch_size=128):
    if source.startswith('s3://'):
        response = s3_client().get_object(**s3_location(source))
        stream = response['Body']
    else:
        stream = open(source, 'rb')
    with closing(stream):
        tail, batch = b'', []
        while block := stream.read(block_size):
            *lines, tail = (tail + block).split(b'\n')
            for line in lines:
                if line.strip():
                    batch.append(line)
                    if len(batch) == batch_size:
                        yield batch
                        batch = []
        if tail.strip():
            batch.append(tail)
        if batch:
            yield batch


def selected(row):
    return row['query'] in QUERIES and any(term in row['title'].lower() for term in ('python', 'питон'))


def stacks(row):
    skills = sorted(set(row['skills']))
    for size in (1, 2, 3):
        yield from itertools.combinations(skills, size)


def map_batch(task):
    index, batch, combine, fail = task
    for attempt in range(2):
        try:
            if fail and index == 0 and attempt == 0:
                raise RuntimeError('simulated mapper failure')
            tuples = (key for line in batch if selected(row := json.loads(line)) for key in stacks(row))
            values = Counter(tuples) if combine else list(tuples)
            return (values.items() if combine else ((key, 1) for key in values)), attempt
        except RuntimeError:
            if attempt:
                raise


def mapreduce(source, workers, combine, fail):
    partitions = [Counter() for _ in range(workers)]
    emitted, retries = 0, 0
    tasks = ((i, batch, combine, fail) for i, batch in enumerate(chunks(source)))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for values, attempt in pool.map(map_batch, tasks, buffersize=2 * workers):
            retries += attempt
            for key, count in values:
                partition = zlib.crc32('\x1f'.join(key).encode()) % workers
                partitions[partition][key] += count
                emitted += 1
    rows = sorted((len(key), *key, *([''] * (3 - len(key))), count)
                  for partition in partitions for key, count in partition.items())
    return rows, {'shuffle_records': emitted, 'mapper_retries': retries}


def sql_count(source, engine, workers):
    sql = (HERE / 'count.sql').read_text(encoding='utf-8')
    if engine == 'duckdb':
        import duckdb

        with duckdb.connect(config={'threads': workers}) as con:
            if source.startswith('s3://'):
                endpoint = urlsplit(os.environ['S3_ENDPOINT'])
                con.execute('LOAD httpfs')
                key, secret, host = ("'" + value.replace("'", "''") + "'" for value in (
                    os.environ['AWS_ACCESS_KEY_ID'], os.environ['AWS_SECRET_ACCESS_KEY'], endpoint.netloc))
                ssl = 'true' if endpoint.scheme == 'https' else 'false'
                con.execute(f'''CREATE SECRET local_rustfs (TYPE s3, KEY_ID {key}, SECRET {secret},
                  ENDPOINT {host}, REGION 'us-east-1', URL_STYLE 'path', USE_SSL {ssl}, SCOPE 's3://hh-lake/')''')
            con.execute('''CREATE TABLE vacancies AS SELECT id, query, title, skills FROM read_json(?,
                format='newline_delimited', columns={id:'VARCHAR',query:'VARCHAR',title:'VARCHAR',skills:'JSON'})''',
                        [source])
            return con.execute(sql).fetchall(), {'version': duckdb.__version__}
    if source.startswith('s3://'):
        raise ValueError('SQLite diagnostic requires a local NDJSON file')
    with closing(sqlite3.connect(':memory:')) as con:
        con.create_function('lower', 1, str.lower)
        con.create_function('json_extract_string', 2, lambda value, path: value)
        con.execute('CREATE TABLE vacancies (id TEXT, query TEXT, title TEXT, skills TEXT)')
        for batch in chunks(source):
            rows = (json.loads(line) for line in batch)
            con.executemany('INSERT INTO vacancies VALUES (?, ?, ?, ?)',
                            ((r['id'], r['query'], r['title'], json.dumps(r['skills'])) for r in rows))
        return con.execute(sql).fetchall(), {'version': sqlite3.sqlite_version}


def csv_output(path, header, rows):
    with path.open('w', encoding='utf-8', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(header)
        writer.writerows(rows)


def analyse(source, out, min_salary):
    by_region, regional_stacks = defaultdict(list), defaultdict(Counter)
    counts, salaries = Counter(), defaultdict(list)
    total, with_skills, with_salary = 0, 0, 0
    for batch in chunks(source):
        for line in batch:
            row = json.loads(line)
            if not selected(row):
                continue
            total += 1
            with_skills += bool(row['skills'])
            with_salary += row['salary'] is not None
            by_region[row['area']].append(row['salary'])
            for key in stacks(row):
                counts[key] += 1
                regional_stacks[row['area']][key] += 1
                if row['salary'] is not None:
                    salaries[key].append(row['salary'])
    region_rows, region_skills, changes = [], [], []
    for region in REGIONS:
        all_salaries = by_region[region]
        valid = [s for s in all_salaries if s is not None]
        region_rows.append((region, len(all_salaries), len(valid), median(valid) if valid else ''))
        for size in (1, 2, 3):
            ordered = sorted(((key, count) for key, count in regional_stacks[region].items()
                              if len(key) == size), key=lambda x: (-x[1], x[0]))
            for key, count in ordered[:5]:
                region_skills.append((region, size, ' + '.join(key), count, count / len(all_salaries)))
    for key, sample in salaries.items():
        if len(key) < 2 or len(sample) < min_salary:
            continue
        base = min(itertools.combinations(key, len(key) - 1), key=lambda s: (-counts[s], s))
        base_median, stack_median = median(salaries[base]), median(sample)
        changes.append((len(key), ' + '.join(key), ' + '.join(base), len(sample), len(salaries[base]),
                        stack_median, base_median, stack_median - base_median))
    csv_output(out / 'regions.csv', ('region', 'vacancies', 'salary_n', 'median_rub'), region_rows)
    csv_output(out / 'region_skills.csv', ('region', 'size', 'stack', 'frequency', 'share'), region_skills)
    csv_output(out / 'salary.csv', ('size', 'stack', 'base', 'stack_n', 'base_n', 'stack_median',
                                   'base_median', 'delta_rub'), sorted(changes, key=lambda x: (x[0], -x[-1], x[1])))
    print(json.dumps({'vacancies': total, 'with_skills': with_skills, 'with_rub_salary': with_salary,
                      'salary_stack_threshold': min_salary, 'salary_comparisons': len(changes)}))


def count_run(args):
    results = []
    for attempt in range(1, args.attempts + 1):
        process, done = psutil.Process(), Event()
        peak = [process.memory_info().rss]

        def watch():
            while not done.is_set():
                peak[0] = max(peak[0], process.memory_info().rss)
                done.wait(0.005)

        watcher = Thread(target=watch)
        watcher.start()
        start = time.perf_counter()
        try:
            rows, info = (mapreduce(args.source, args.workers, args.mode == 'combined', args.fail_mapper)
                          if args.mode in {'combined', 'baseline'} else
                          sql_count(args.source, args.mode, args.workers))
            elapsed = time.perf_counter() - start
        finally:
            done.set()
            watcher.join()
        results.append(rows)
        print(json.dumps(dict(mode=args.mode, attempt=attempt, seconds=round(elapsed, 6),
                              peak_rss_mib=round(peak[0] / (1024 ** 2), 3), **info)))
    if any(rows != results[0] for rows in results[1:]):
        raise ValueError('Frequency repeat mismatch')
    for size in (1, 2, 3):
        matching = [r for r in results[0] if r[0] == size]
        csv_output(args.out / f'skills-{size}.csv', ('size', 'first', 'second', 'third', 'frequency'), matching)
        print(json.dumps(dict(size=size, unique=len(matching), total=sum(r[-1] for r in matching))))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=['upload', 'combined', 'baseline', 'duckdb', 'sqlite', 'analyse', 'verify', 'publish'])
    parser.add_argument('--source', default=S3)
    parser.add_argument('--out', type=Path, default=Path('runs'))
    parser.add_argument('--reference', type=Path)
    parser.add_argument('--workers', type=int, default=4)
    parser.add_argument('--attempts', type=int, default=1)
    parser.add_argument('--min-salary', type=int, default=5)
    parser.add_argument('--fail-mapper', action='store_true')
    args = parser.parse_args()
    if min(args.workers, args.attempts, args.min_salary) < 1:
        parser.error('workers, attempts and min-salary must be positive')
    if args.mode == 'upload':
        client = s3_client()
        location = s3_location(S3)
        if location['Bucket'] not in {b['Name'] for b in client.list_buckets()['Buckets']}:
            client.create_bucket(Bucket=location['Bucket'])
        client.upload_file(args.source, location['Bucket'], location['Key'])
        print(json.dumps({'object': S3, 'bytes': client.head_object(**location)['ContentLength']}))
    elif args.mode == 'publish':
        client = s3_client()
        for size in (1, 2, 3):
            name = f'skills-{size}.csv'
            key = f'results/python/{name}'
            client.upload_file(str(args.out / name), 'hh-lake', key)
            print(f"s3://hh-lake/{key}: {client.head_object(Bucket='hh-lake', Key=key)['ContentLength']} bytes")
    elif args.mode == 'verify':
        if args.reference is None:
            parser.error('verify requires --reference')
        for size in (1, 2, 3):
            name = f'skills-{size}.csv'
            if (args.out / name).read_bytes() != (args.reference / name).read_bytes():
                sys.exit(f'{name}: mismatch')
            print(f'{name}: identical')
    else:
        args.out.mkdir(parents=True, exist_ok=True)
        if args.mode == 'analyse':
            analyse(args.source, args.out, args.min_salary)
        else:
            count_run(args)


if __name__ == '__main__':
    main()
