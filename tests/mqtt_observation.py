"""Process counters and incremental evidence for the isolated loopback runner."""
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import plistlib
import re
import signal
import subprocess
import sys
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[1]

if sys.platform == 'darwin':
    import ctypes as c

    # sys/resource.h, RUSAGE_INFO_V2 through ri_diskio_byteswritten.
    class _Usage(c.Structure):
        _fields_ = [('uuid', c.c_ubyte * 16), ('before_rss', c.c_uint64 * 6),
                    ('resident_size', c.c_uint64), ('before_writes', c.c_uint64 * 10),
                    ('diskio_byteswritten', c.c_uint64)]

    _query = c.CDLL('/usr/lib/libproc.dylib', use_errno=True).proc_pid_rusage
    _query.argtypes = [c.c_int, c.c_int, c.POINTER(_Usage)]

    def _usage(pid):
        usage = _Usage()
        if _query(pid, 2, c.byref(usage)) != 0:
            error = c.get_errno()
            raise OSError(error, os.strerror(error))
        return usage


def resident_kib(pid):
    """Low-overhead point sample for the active publication interval."""
    if sys.platform == 'darwin':
        return _usage(pid).resident_size // 1024
    if sys.platform == 'linux':
        pages = int(Path(f'/proc/{pid}/statm').read_text().split()[1])
        return pages * os.sysconf('SC_PAGE_SIZE') // 1024
    raise RuntimeError('Process sampling requires Linux or macOS')


def written_bytes(pid):
    """Kernel-accounted disk writes of this broker, not SSD media writes."""
    if sys.platform == 'linux':
        for line in Path(f'/proc/{pid}/io').read_text().splitlines():
            if line.startswith('write_bytes:'):
                return int(line.split()[1])
        raise RuntimeError('Missing Linux process write counter')
    if sys.platform == 'darwin':
        return _usage(pid).diskio_byteswritten
    raise RuntimeError('Process write counters require Linux or macOS')


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec='seconds')


def _probe(*command):
    """Optional local probes. Never include command errors or the environment."""
    try:
        return subprocess.check_output(command, cwd=ROOT, timeout=3, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.SubprocessError):
        return b''


def _text(*command):
    return _probe(*command).decode('utf-8', 'replace') or None


def _read(path):
    try:
        return Path(path).read_text(errors='replace').strip()
    except OSError:
        return ''


def hardware():
    # The broker's temporary Fjall directory can be on a different volume
    # from the executable. Do not persist mount paths, hostnames or disk IDs.
    tmp = tempfile.gettempdir()
    disk = dict(filesystem=None, medium=None, interface=None)
    info = dict(os=platform.system(), release=platform.release(), arch=platform.machine(),
                cpu=None, logical_cpus=os.cpu_count(), memory_bytes=None, storage=disk)
    if sys.platform == 'darwin':
        info['os_version'] = platform.mac_ver()[0]
        info['cpu'] = _text('/usr/sbin/sysctl', '-n', 'machdep.cpu.brand_string')
        memory = _text('/usr/sbin/sysctl', '-n', 'hw.memsize')
        if memory and memory.isdecimal():
            info['memory_bytes'] = int(memory)
        lines = _probe('/bin/df', '-P', tmp).splitlines()
        if len(lines) > 1 and lines[-1].startswith(b'/dev/'):
            device = lines[-1].split()[0]
            raw = _probe('/usr/sbin/diskutil', 'info', '-plist', device)
            if raw:
                try:
                    volume = plistlib.loads(raw)
                except (ValueError, plistlib.InvalidFileException):
                    return info
                disk.update(filesystem=volume.get('FilesystemType'), interface=volume.get('BusProtocol'))
                if 'SolidState' in volume:
                    disk['medium'] = 'ssd' if volume['SolidState'] else 'rotational'
    elif sys.platform.startswith('linux'):
        model = re.search(r'^(?:model name|Hardware)\s*:\s*(.+)', _read('/proc/cpuinfo'), re.M)
        info['cpu'] = model[1] if model else None
        memory = re.search(r'^MemTotal:\s*(\d+) kB', _read('/proc/meminfo'), re.M)
        if memory:
            info['memory_bytes'] = int(memory[1]) * 1024
        disk['filesystem'] = _text('findmnt', '-n', '-o', 'FSTYPE', '-T', tmp)
        dev = os.stat(tmp).st_dev
        block = Path(f'/sys/dev/block/{os.major(dev)}:{os.minor(dev)}')
        if block.exists():
            block = block.resolve()
            if (block/'partition').exists():
                block = block.parent
            rotational = _read(block/'queue/rotational')
            disk['medium'] = {'0': 'non-rotational', '1': 'rotational'}.get(rotational)
            disk['interface'] = _text('lsblk', '-dn', '-o', 'TRAN', '/dev/' + block.name)
    return info


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def metadata(args, runner):
    options = {k: v for k, v in vars(args).items() if k not in ('report_dir', 'bin_dir', 'baseline')}
    workload = dict(options, publisher_protocol='5.0', subscriber_protocol='3.1.1',
                    transport='TLS' if options.get('tls') else 'TCP')
    if runner == 'fanout':
        workload.update(qos=1, publishers=1, pattern='local/jobs/+',
                        clients=1 + args.subscribers + args.workers)
        if args.hold_first:
            workload['held_worker_protocol'] = '5.0'
    else:
        workload.update(payload_bytes=32, publishers=args.pairs, window=1)
    # A supplied --bin-dir may contain an older build. Keep workspace hints
    # separate from the actual fingerprints of the programs being launched.
    fjall = re.search(r'^name = "fjall"\nversion = "([^"]+)"', _read(ROOT/'Cargo.lock'), re.M)
    workspace = dict(head=_text('git', 'rev-parse', 'HEAD'), rustc=_text('rustc', '--version'),
                     fjall_lock=fjall[1] if fjall else None)
    files = ['mqtt_load.py', 'mqtt_observation.py', 'test_broker.py']
    if options.get('tls'):
        files.append('test_tls.py')
    if runner == 'fanout':
        files.append('mqtt_fanout.py')
    scripts = {name: sha256(ROOT/'tests'/name) for name in files}
    return dict(schema=1, scripts=scripts, run_id=uuid.uuid4().hex, started_at=timestamp(), runner=runner,
                python=platform.python_version(), hardware=hardware(), workspace=workspace,
                broker_sha256=sha256(args.bin_dir/'motemq-broker'),
                cli_sha256=sha256(args.bin_dir/'motemqctl'), workload=workload)


def add_report_args(parser):
    parser.add_argument('--report-dir', type=Path, help='create a new directory for this run')
    parser.add_argument('--baseline', type=Path, help='compare with a completed matching report directory')


def metrics(result):
    meta = result['metadata']
    if meta['runner'] == 'fanout':
        rate = 'publishes_per_second'
        sample = result['samples'][-1]
    else:
        rate = 'confirmed_per_second' if meta['workload']['durable'] else 'messages_per_second'
        sample = result
    values = dict(rate=result[rate])
    if meta['workload']['qos']:
        values['puback_p99_ms'] = sample['publish_ack_ms']['p99']
    if any(type(v) not in (int, float) or not math.isfinite(v) or v < 0 for v in values.values()):
        raise ValueError('Invalid benchmark metrics')
    return rate, values


def read_baseline(directory, current):
    # Validate before launching a broker, especially for a long soak.
    try:
        state = json.loads((directory/'status.json').read_text())
        if state['state'] != 'complete':
            raise ValueError('Baseline did not complete')
        result = json.loads((directory/'result.json').read_text())
        previous = result['metadata']
        if previous != json.loads((directory/'metadata.json').read_text()) or previous['run_id'] != state['run_id']:
            raise ValueError('Baseline files are from different runs')
        for key in ('schema', 'runner', 'workload', 'scripts'):
            if previous[key] != current[key]:
                raise ValueError(f'Baseline {key} mismatch')
        if (result['dropped'] != 0 or result['verified'] <= 0 or result['verified'] != state['verified']
                or not re.fullmatch('[a-f0-9]{64}', previous['broker_sha256'])
                or not isinstance(previous['hardware'], dict)):
            raise ValueError('Invalid baseline result')
        metrics(result)
        return result
    except (OSError, LookupError, TypeError, json.JSONDecodeError) as error:
        raise ValueError('Invalid baseline report directory') from error


def hardware_matches(previous, current):
    # Two absent measurements cannot establish a hardware match.
    if previous != current:
        return False
    if not all(current.get(key) for key in ('os', 'release', 'arch', 'cpu', 'logical_cpus', 'memory_bytes')):
        return None
    if not all(current.get('storage', {}).get(key) for key in ('filesystem', 'medium', 'interface')):
        return None
    return True


def comparison(baseline, current):
    previous = baseline['metadata']
    old = metrics(baseline)[1]
    rate, new = metrics(current)
    result = dict(baseline_id=previous['run_id'], baseline_broker_sha256=previous['broker_sha256'],
                  hardware_matches=hardware_matches(previous['hardware'], current['metadata']['hardware']),
                  rate_metric=rate)
    for key, value in new.items():
        change = round((value / old[key] - 1) * 100, 2) if old[key] else None
        result[key] = dict(baseline=old[key], current=value, change_percent=change)
    return result


class Report:
    def __init__(self, args, runner):
        self.directory = args.report_dir
        self.metadata = metadata(args, runner)
        self.baseline = read_baseline(args.baseline, self.metadata) if args.baseline else None
        self.status = dict(self.metadata['workload'], started_at=self.metadata['started_at'],
                           runner_pid=os.getpid(), run_id=self.metadata['run_id'])
        if self.directory:
            self.directory.mkdir(parents=True, exist_ok=False)
            self.save('metadata.json', self.metadata)
            self.update('starting')

    def save(self, name, value):
        temp = self.directory / (name + '.tmp')
        temp.write_text(json.dumps(value, sort_keys=True, indent=2) + '\n')
        temp.replace(self.directory / name)

    def update(self, state, **data):
        if self.directory:
            self.status.update(data, state=state, updated_at=timestamp())
            self.save('status.json', self.status)
            if state == 'running' and 'sample' in data:
                with (self.directory / 'samples.jsonl').open('a') as log:
                    print(json.dumps(self.status, sort_keys=True), file=log)

    def finish(self, result):
        result['metadata'] = self.metadata
        if self.baseline:
            result['comparison'] = comparison(self.baseline, result)
        if self.directory:
            self.save('result.json', result)
            self.update('complete', **{k: result[k] for k in ('verified', 'occupied_after') if k in result})


@contextmanager
def recording(args, runner):
    # Give the broker context a chance to stop the process and remove its
    # temporary database before marking an interrupted run.
    old = signal.signal(signal.SIGTERM, signal.default_int_handler)
    try:
        report = Report(args, runner)
        try:
            yield report
        except KeyboardInterrupt:
            report.update('interrupted')
            raise SystemExit(130) from None
        except Exception as exc:
            # Assertion messages include useful protocol failures such as quota
            # refusals. System errors can contain paths or subprocess arguments.
            detail = str(exc) if isinstance(exc, RuntimeError) else None
            report.update('failed', error=type(exc).__name__, detail=detail)
            raise
    finally:
        signal.signal(signal.SIGTERM, old)
