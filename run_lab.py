import argparse
from datetime import datetime
import json
import math
from pathlib import Path
import re
import secrets
import subprocess
from tempfile import TemporaryDirectory
import time


ROOT = Path(__file__).resolve().parent
IMAGE = 'vk-lab5-pairs:local'
MIB = 1024 ** 2
BASE = json.loads((ROOT / 'manifests/job.json').read_text())


def cpu_milli(value):
    match = re.fullmatch(r'([0-9]+(?:\.[0-9]+)?)([mun]?)', value)
    if not match:
        raise ValueError(f'Unsupported CPU quantity {value}')
    return math.ceil(float(match[1]) * {'': 1000, 'm': 1, 'u': .001, 'n': .000001}[match[2]])


def require(test, message):
    if not test:
        raise RuntimeError(message)


def wait_for(check, message, seconds=100):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        if value := check():
            return value
        time.sleep(1)
    raise TimeoutError(message)


def run(context, out, skip_build, kubeconfig=None):
    require(context == 'docker-desktop' or context.startswith('kind-'),
            'Choose a local docker-desktop or kind-* context')
    suffix = datetime.now().strftime('%m%d%H%M%S')
    namespace = 'vk-lab5-' + suffix
    quota_ns = namespace + '-quota'
    out.mkdir(parents=True, exist_ok=False)

    def command(args, filename=None, stdin=None, input_file=None, success=True, timeout=100, private=False):
        argv = [str(x) for x in args]
        if filename:
            print(f'[{datetime.now():%H:%M:%S}] {filename}', flush=True)
        if input_file is None:
            result = subprocess.run(argv, cwd=ROOT, input=stdin, encoding='utf-8',
                                    errors='replace', capture_output=True, timeout=timeout)
        else:
            with input_file.open('rb') as binary:
                result = subprocess.run(argv, cwd=ROOT, stdin=binary, encoding='utf-8',
                                        errors='replace', capture_output=True, timeout=timeout)
        if filename:
            (out / filename).write_text(
                '$ ' + subprocess.list2cmdline(argv) + '\n' +
                (result.stdout + result.stderr if not private else '(secret payload omitted)\n'),
                encoding='utf-8')
        if success and result.returncode:
            raise RuntimeError(f'{argv[:4]} failed: {result.stderr.strip()}')
        return result

    def kube(*args, ns=namespace, **kwargs):
        return command([*kubectl, '--context', context, '--request-timeout=70s', '-n', ns, *args], **kwargs)

    def get(*args, ns=namespace):
        return json.loads(kube('get', *args, '-o', 'json', ns=ns).stdout)

    def create(obj, filename, ns=namespace, success=True, private=False):
        if not private:
            (out / (filename + '.json')).write_text(json.dumps(obj, indent=2), encoding='utf-8')
        return kube('create', '-f', '-', ns=ns, stdin=json.dumps(obj),
                    filename=filename + '.log', success=success, private=private)

    def pods(job):
        return get('pods', '-l', f'job-name={job}')['items']

    def job(name, mode, limit, request='32Mi', s3=False, indexed=False):
        spec = json.loads(json.dumps(BASE))
        spec['metadata']['name'] = name
        if indexed:
            spec['spec'].update(completionMode='Indexed', completions=4, parallelism=4)
        container = spec['spec']['template']['spec']['containers'][0]
        container['args'] = [mode]
        container['resources']['requests']['memory'] = request
        container['resources']['limits']['memory'] = limit
        if s3:
            container['envFrom'] = [{'secretRef': {'name': 'lab5-s3'}}]
        return spec

    def finish_job(name, expected='Completed'):
        def ended():
            state = get('job', name)['status']
            terminal = next((c['type'] for c in state.get('conditions', [])
                             if c['status'] == 'True' and c['type'] in ('Complete', 'Failed')), None)
            if terminal:
                return terminal
            for pod in pods(name):
                for container in pod['status'].get('containerStatuses', []):
                    reason = container.get('state', {}).get('waiting', {}).get('reason')
                    if reason in ('ErrImageNeverPull', 'ImagePullBackOff', 'CreateContainerConfigError'):
                        return 'Blocked'
            return None

        terminal = None
        try:
            terminal = wait_for(ended, f'Job {name} did not finish', seconds=200)
        except TimeoutError:
            pass
        kube('describe', 'job', name, filename=f'{name}-job.log')
        results = []
        for pod in pods(name):
            pn = pod['metadata']['name']
            kube('describe', 'pod', pn, filename=f'{pn}-describe.log')
            log = kube('logs', pn, filename=f'{pn}.log', success=False).stdout
            states = pod.get('status', {}).get('containerStatuses', [])
            state = states[0].get('state', {}) if states else {}
            reason = (state.get('terminated') or state.get('waiting') or {}).get('reason')
            results.append((reason, log))
        expected_job = 'Failed' if expected == 'OOMKilled' else 'Complete'
        require(terminal == expected_job and len(results) > 0 and
                all(reason == expected for reason, _ in results),
                f'{name}: wanted {expected}, got {terminal} {[r for r, _ in results]}')
        return [log for _, log in results]

    def resource_pod(name, cpu, priority=None):
        spec = {
            'restartPolicy': 'Never', 'nodeSelector': {'kubernetes.io/hostname': node_label},
            'terminationGracePeriodSeconds': 1, 'automountServiceAccountToken': False,
            'containers': [{'name': 'reserve', 'image': IMAGE, 'imagePullPolicy': 'Never',
                            'command': ['python', '-c', 'import time; time.sleep(600)'],
                            'resources': {'requests': {'cpu': cpu, 'memory': '32Mi'},
                                          'limits': {'cpu': cpu, 'memory': '64Mi'}}}]
        }
        if priority:
            spec['priorityClassName'] = priority
        return {'apiVersion': 'v1', 'kind': 'Pod', 'metadata': {'name': name}, 'spec': spec}

    def pod_events(name, uid=None):
        event_list = get('events', '--field-selector', f'involvedObject.name={name}')['items']
        return [e for e in event_list if uid is None or e.get('involvedObject', {}).get('uid') == uid]

    kubectl = ['kubectl']
    if kubeconfig is not None:
        require(kubeconfig.is_file(), f'Kubeconfig file not found: {kubeconfig}')
        kubectl += ['--kubeconfig', str(kubeconfig)]
    contexts = command([*kubectl, 'config', 'get-contexts', '-o', 'name'],
                       filename='contexts.log', timeout=10).stdout.split()
    require(context in contexts, f'Kubernetes context {context!r} is missing. '
            f'Visible contexts: {", ".join(contexts) or "(none)"}. '
            'Check kubectl config get-contexts and pass --kubeconfig with the local config path.')
    nodes = json.loads(kube('get', 'nodes', '-o', 'json', filename='nodes.json.log').stdout)['items']
    available = [n for n in nodes if not n['spec'].get('unschedulable') and not n['spec'].get('taints')
                 and any(c['type'] == 'Ready' and c['status'] == 'True'
                         for c in n['status']['conditions'])]
    require(bool(available), 'No Ready untainted local node')
    node = max(available, key=lambda n: cpu_milli(n['status']['allocatable']['cpu']))
    node_name = node['metadata']['name']
    node_label = node['metadata']['labels']['kubernetes.io/hostname']
    desktop_kind = context == 'docker-desktop' and node['spec'].get('providerID', '').startswith('kind://docker/desktop/')
    docker = ['docker', '--context', 'desktop-linux']
    if not skip_build:
        command([*docker, 'build', '-t', IMAGE, '.'],
                filename='build.log', timeout=900)
        if context.startswith('kind-'):
            command(['kind', 'load', 'docker-image', IMAGE, '--name', context[5:]],
                    filename='kind-load.log', timeout=300)
    if desktop_kind:
        for item in available:
            require(item['spec'].get('providerID', '').startswith('kind://docker/desktop/'),
                    'Unexpected node provider in Docker Desktop kind')
        name_filter = ['--filter', 'label=io.x-k8s.kind.cluster=desktop']
        kind_nodes = command([*docker, 'ps', *name_filter, '--format', '{{.Names}}'],
                             filename='kind-nodes.log').stdout.split()
        missing = [item['metadata']['name'] for item in available if item['metadata']['name'] not in kind_nodes]
        require(not missing, 'Docker Desktop kind nodes are hidden or unavailable: ' + ', '.join(missing) +
                '. Enable Show system containers in the Docker Desktop Kubernetes view.')
        with TemporaryDirectory(prefix='vk-lab5-image-') as temporary:
            archive = Path(temporary) / 'pairs-image.tar'
            command([*docker, 'image', 'save', '-o', archive, IMAGE], filename='kind-image-save.log', timeout=180)
            for item in available:
                name = item['metadata']['name']
                platform = 'linux/' + item['status']['nodeInfo']['architecture']
                command([*docker, 'exec', '-i', name, 'ctr', '--namespace=k8s.io', 'images', 'import',
                         '--platform', platform, '--digests', '-'],
                        filename=f'kind-import-{name}.log', input_file=archive, timeout=180)
                command([*docker, 'exec', name, 'crictl', 'inspecti', IMAGE],
                        filename=f'kind-image-{name}.log', timeout=30)
    kube('create', 'namespace', namespace, filename='namespace.log')
    kube('create', 'namespace', quota_ns, filename='quota-namespace.log')
    cleanup = []
    try:
        create(job('pairs-oom', 'single', '8Mi', '8Mi'), 'pairs-oom')
        finish_job('pairs-oom', 'OOMKilled')
        create(job('pairs-profile', 'single', '128Mi'), 'pairs-profile')
        profile = json.loads(finish_job('pairs-profile')[0].strip().splitlines()[-1])
        peak = profile['cgroup_peak_bytes']
        require(isinstance(peak, int) and peak > 0, 'Container cgroup memory peak unavailable')
        limit = max(32, math.ceil(peak * 1.25 / MIB))
        create(job('pairs-tuned', 'single', f'{limit}Mi'), 'pairs-tuned')
        tuned = json.loads(finish_job('pairs-tuned')[0].strip().splitlines()[-1])

        key, secret = 'VKLAB5LOCAL', secrets.token_hex(24)
        cred = {'apiVersion': 'v1', 'kind': 'Secret', 'metadata': {'name': 'lab5-s3'},
                'stringData': {'AWS_ACCESS_KEY_ID': key, 'AWS_SECRET_ACCESS_KEY': secret,
                               'S3_ENDPOINT': 'http://rustfs:9000'}}
        create(cred, 's3-credentials', private=True)
        kube('apply', '-f', 'manifests/rustfs.yaml', filename='rustfs-apply.log')
        kube('rollout', 'status', 'deployment/rustfs', '--timeout=65s', filename='rustfs-ready.log')
        kube('get', 'pvc,pod,service', '-o', 'wide', filename='rustfs-state.log')
        create(job('s3-seed', 'seed', '160Mi', s3=True), 's3-seed')
        migration = [json.loads(line) for line in finish_job('s3-seed')[0].strip().splitlines()]
        create(job('pairs-map', 'map', '160Mi', s3=True, indexed=True), 'pairs-map')
        mapped = [json.loads(log.strip().splitlines()[-1]) for log in finish_job('pairs-map')]
        require(sorted(m['shard'] for m in mapped) == [0, 1, 2, 3], 'Missing indexed map output')
        create(job('pairs-reduce', 'reduce', '160Mi', s3=True), 'pairs-reduce')
        reduced = json.loads(finish_job('pairs-reduce')[0].strip().splitlines()[-1])
        require(reduced['matched_lab3'] and tuned['top10'] == reduced['top10'], 'Top 10 mismatch')
        (out / 'top10.csv').write_text('size,first,second,third,frequency\n' +
                                      '\n'.join(reduced['top10']) + '\n', encoding='utf-8')

        kube('describe', 'node', node_name, filename='node-before-scheduling.log')
        used = 0
        for pod in get('pods', '-A', '--field-selector', f'spec.nodeName={node_name}')['items']:
            if pod['status']['phase'] in ('Succeeded', 'Failed'):
                continue
            spec = pod['spec']
            require(not (spec.get('priority', 0) < 0 and pod['metadata']['namespace'] != namespace),
                    'Select a local node without unrelated negative-priority pods')
            require(not spec.get('resources', {}).get('requests'),
                    'Select a local node without pod-level resource requests')
            ordinary = sum(cpu_milli(c.get('resources', {}).get('requests', {}).get('cpu', '0'))
                           for c in spec['containers'])
            require(not any(c.get('restartPolicy') == 'Always' for c in spec.get('initContainers', [])),
                    'Select a local node without restartable init sidecars')
            init = max((cpu_milli(c.get('resources', {}).get('requests', {}).get('cpu', '0'))
                        for c in spec.get('initContainers', [])), default=0)
            used += max(ordinary, init) + cpu_milli(spec.get('overhead', {}).get('cpu', '0'))
        remaining = cpu_milli(node['status']['allocatable']['cpu']) - used
        require(remaining >= 800, f'Need at least 800m free CPU on {node_name}, got {remaining}m')
        reserved = f'{remaining - 150}m'
        low, high = namespace + '-low', namespace + '-high'
        for name, value in ((low, -10), (high, 0)):
            create({'apiVersion': 'scheduling.k8s.io/v1', 'kind': 'PriorityClass',
                    'metadata': {'name': name}, 'value': value, 'globalDefault': False,
                    'preemptionPolicy': 'PreemptLowerPriority'}, name)
        create(resource_pod('cpu-holder', reserved, low), 'cpu-holder')
        cleanup.append((namespace, 'cpu-holder'))
        wait_for(lambda: get('pod', 'cpu-holder')['status']['phase'] == 'Running', 'CPU holder')
        holder_uid = get('pod', 'cpu-holder')['metadata']['uid']
        create(resource_pod('cpu-waiter', '300m', low), 'cpu-waiter')
        cleanup.append((namespace, 'cpu-waiter'))
        wait_for(lambda: any(e['reason'] == 'FailedScheduling' and 'Insufficient cpu' in e['message']
                             for e in pod_events('cpu-waiter')), 'Insufficient CPU event')
        kube('describe', 'pod', 'cpu-waiter', filename='cpu-pending.log')
        create(resource_pod('cpu-high', '300m', high), 'cpu-high')
        cleanup.append((namespace, 'cpu-high'))
        wait_for(lambda: get('pod', 'cpu-high')['status']['phase'] == 'Running', 'High-priority pod')
        victim = wait_for(lambda: next((e for e in pod_events('cpu-holder', holder_uid)
                                        if e['reason'] == 'Preempted'), None), 'Preempted event')
        kube('get', 'events', '--sort-by=.metadata.creationTimestamp', filename='scheduling-events.log')
        kube('describe', 'pod', 'cpu-high', filename='cpu-high-running.log')
        wait_for(lambda: get('pod', 'cpu-waiter')['status']['phase'] == 'Running', 'Waiter after preemption')
        kube('get', 'pods', '-o', 'wide', filename='scheduling-final.log')

        kube('apply', '-f', 'manifests/quota.yaml', ns=quota_ns, filename='quota-apply.log')
        wait_for(lambda: get('resourcequota', 'lab5-budget', ns=quota_ns)['status'].get('hard'), 'Quota ready')
        create(resource_pod('quota-first', '100m'), 'quota-first', ns=quota_ns)
        cleanup.append((quota_ns, 'quota-first'))
        kube('describe', 'resourcequota', 'lab5-budget', ns=quota_ns, filename='quota-used.log')
        rejection = create(resource_pod('quota-second', '100m'), 'quota-second', ns=quota_ns, success=False)
        require(rejection.returncode and 'exceeded quota' in rejection.stderr, 'Expected quota rejection')
        summary = dict(namespace=namespace, quota_namespace=quota_ns, node=node_name,
                       oom_limit_mib=8, profile=profile, tuned_limit_mib=limit, tuned=tuned,
                       migration=migration, mapped=mapped, reduced=reduced, free_cpu_milli=remaining,
                       cpu_holder_request=reserved, preemption=victim['message'], quota=rejection.stderr.strip())
        (out / 'summary.json').write_text(json.dumps(summary, indent=2), encoding='utf-8')
        print(json.dumps(summary, indent=2))
    finally:
        for ns, name in cleanup:
            kube('delete', 'pod', name, '--ignore-not-found', '--wait=false', ns=ns,
                 success=False, filename=f'{name}-cleanup.log')
        print(f'Namespaces: {namespace}, {quota_ns}. Logs: {out}', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Run all experiments on a local Kubernetes cluster')
    parser.add_argument('--context', default='docker-desktop')
    parser.add_argument('--kubeconfig', type=Path, help='Use this file instead of the default kubeconfig')
    parser.add_argument('--output', type=Path, default=ROOT / 'logs' / datetime.now().strftime('%Y%m%d-%H%M%S'))
    parser.add_argument('--skip-build', action='store_true', help='Use an image already available to the nodes')
    args = parser.parse_args()
    try:
        run(args.context, args.output.resolve(), args.skip_build,
            args.kubeconfig.resolve() if args.kubeconfig is not None else None)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        parser.exit(1, f'{error}\nLogs: {args.output.resolve()}\n')
