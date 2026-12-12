import argparse
from collections import Counter
import csv
import hashlib
import json
import os
from pathlib import Path
import sys

from pipeline import chunks, map_batch, s3_client

HERE = Path(__file__).resolve().parent
BUCKET = 'hh-lake'
KEY = 'vacancies/hh-it-ai.ndjson'
SHARDS = 4
HEADER = ('size', 'first', 'second', 'third', 'frequency')


def memory():
    if sys.platform == 'win32':
        import psutil
        peak = psutil.Process().memory_info().peak_wset
    else:
        import resource
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        if sys.platform != 'darwin':
            peak *= 1024
    for path in ('/sys/fs/cgroup/memory.peak', '/sys/fs/cgroup/memory/memory.max_usage_in_bytes'):
        try:
            cgroup = int(Path(path).read_text().strip())
            break
        except (OSError, ValueError):
            cgroup = None
    return {'peak_rss_bytes': peak, 'cgroup_peak_bytes': cgroup}


def calculate(source):
    counts = Counter()
    for index, batch in enumerate(chunks(str(source))):
        mapped, _ = map_batch((index, batch, True, False))
        counts.update({key: count for key, count in mapped if len(key) == 2})
    return counts


def tables(counts, path):
    path.mkdir(parents=True, exist_ok=True)
    lexical = sorted(counts.items())
    leaders = sorted(lexical, key=lambda row: (-row[1], row[0]))[:10]
    for name, rows in (('skills-2.csv', lexical), ('top10.csv', leaders)):
        with (path / name).open('w', encoding='utf-8', newline='') as stream:
            writer = csv.writer(stream)
            writer.writerow(HEADER)
            writer.writerows((2, a, b, '', count) for (a, b), count in rows)


def read_reference(path):
    with path.open(encoding='utf-8', newline='') as stream:
        return Counter({(r['first'], r['second']): int(r['frequency']) for r in csv.DictReader(stream)})


def assert_match(counts, reference, output):
    tables(counts, output)
    expected = read_reference(reference)
    if counts != expected or (output / 'skills-2.csv').read_bytes() != reference.read_bytes():
        raise ValueError('Pair counts differ from Lab 3')
    print(json.dumps({'matched_lab3': True, 'unique_pairs': len(counts),
                      'total': counts.total(), 'top10': (output / 'top10.csv').read_text().splitlines()[1:],
                      **memory()}))


def split(source):
    batches = source.read_bytes().splitlines(keepends=True)
    return [b''.join(batches[len(batches) * i // SHARDS:len(batches) * (i + 1) // SHARDS])
            for i in range(SHARDS)]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('mode', choices=['single', 'local-shards', 'seed', 'map', 'reduce'])
    parser.add_argument('--source', type=Path, default=HERE / 'data/hh-it-ai.ndjson')
    parser.add_argument('--reference', type=Path, default=HERE / 'data/skills-2-reference.csv')
    parser.add_argument('--output', type=Path, default=Path('/tmp/result'))
    args = parser.parse_args()
    if args.mode == 'single':
        assert_match(calculate(args.source), args.reference, args.output)
    elif args.mode == 'local-shards':
        counts = Counter()
        args.output.mkdir(parents=True, exist_ok=True)
        parts = split(args.source)
        if b''.join(parts) != args.source.read_bytes():
            raise ValueError('Shards do not reproduce the source')
        for i, part in enumerate(parts):
            filename = args.output / f'part-{i}.ndjson'
            filename.write_bytes(part)
            counts.update(calculate(filename))
        assert_match(counts, args.reference, args.output)
    elif args.mode == 'seed':
        client = s3_client()
        buckets = {b['Name'] for b in client.list_buckets()['Buckets']}
        objects = [('vacancies', path.name, path.read_bytes())
                   for path in sorted((HERE / 'data/lab2').glob('*')) if path.is_file()]
        objects.append((BUCKET, KEY, args.source.read_bytes()))
        objects.extend((BUCKET, f'parts/part-{i}.ndjson', part)
                       for i, part in enumerate(split(args.source)))
        for bucket, key, body in objects:
            if bucket not in buckets:
                client.create_bucket(Bucket=bucket)
                buckets.add(bucket)
            client.put_object(Bucket=bucket, Key=key, Body=body)
            stored = client.head_object(Bucket=bucket, Key=key)['ContentLength']
            if stored != len(body):
                raise ValueError('Uploaded object has unexpected length')
            with client.get_object(Bucket=bucket, Key=key)['Body'] as remote:
                if remote.read() != body:
                    raise ValueError(f'Uploaded object differs: {bucket}/{key}')
            print(json.dumps(dict(bucket=bucket, key=key, bytes=stored, sha256=hashlib.sha256(body).hexdigest())))
    elif args.mode == 'map':
        index = int(os.environ['JOB_COMPLETION_INDEX'])
        if not 0 <= index < SHARDS:
            raise ValueError(f'Unexpected shard index: {index}')
        counts = calculate(f's3://{BUCKET}/parts/part-{index}.ndjson')
        rows = [(a, b, count) for (a, b), count in sorted(counts.items())]
        s3_client().put_object(Bucket=BUCKET, Key=f'partials/{index}.json', Body=json.dumps(rows).encode())
        print(json.dumps(dict(shard=index, unique_pairs=len(counts), total=counts.total(), **memory())))
    else:
        counts = Counter()
        client = s3_client()
        for i in range(SHARDS):
            with client.get_object(Bucket=BUCKET, Key=f'partials/{i}.json')['Body'] as body:
                counts.update({(a, b): count for a, b, count in json.load(body)})
        assert_match(counts, args.reference, args.output)
        for name in ('skills-2.csv', 'top10.csv'):
            client.put_object(Bucket=BUCKET, Key=f'results/{name}', Body=(args.output / name).read_bytes())


if __name__ == '__main__':
    main()
