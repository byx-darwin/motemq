"""Check the literal links and test commands used in MoteMQ's active guides."""
import ast
import fnmatch
from pathlib import Path
import re
import shlex
import sys
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[1]
GUIDES = ('AGENTS.md', 'README.md', 'docs/agents/verification.md')


def local(path):
    # Links may go up from docs/agents, but never follow them out of the repo.
    try:
        target = path.resolve()
        relative = target.relative_to(ROOT)
        if not {'.local', '.git'}.intersection(relative.parts) and target.exists():
            return target
    except (OSError, RuntimeError, ValueError):
        pass
    return None


def test_exists(name):
    module, *members = name.split('.')
    if not all(part.isidentifier() for part in (module, *members)):
        return False
    path = local(ROOT/'tests'/(module + '.py'))
    if not path or not path.is_file():
        return False
    if members:
        # Do not import test modules. The guide only uses explicit class/method names.
        try:
            node = ast.parse(path.read_text(encoding='utf-8'))
        except (OSError, SyntaxError, UnicodeError):
            return False
        for part in members:
            node = next((x for x in node.body if getattr(x, 'name', None) == part
                         and isinstance(x, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef))), None)
            if node is None:
                return False
    return True


def missing_entries(command, modules, full_suite=False):
    match = re.search(r'(?:^|\s)python3\s+(.+)', command)
    if not match:
        return
    args = shlex.split(match[1])
    while args and args[0] in ('-B', '-I'):
        args.pop(0)
    if args[:2] == ['-m', 'unittest']:
        if args[2:3] == ['discover']:
            pattern = args[args.index('-p') + 1] if '-p' in args else 'test*.py'
            matched = set(fnmatch.filter(modules, pattern))
            if not matched:
                yield pattern
            if full_suite:
                yield from sorted(set(fnmatch.filter(modules, 'test*.py')) - matched)
        else:
            for name in args[2:]:
                if not name.startswith('-') and not test_exists(name):
                    yield name
    elif args and args[0].endswith('.py'):
        path = local(ROOT/args[0])
        if not path or not path.is_file():
            yield args[0]


def main():
    errors = []
    files = {}
    for name in (*GUIDES, 'Makefile'):
        path = local(ROOT/name)
        try:
            if not path:
                raise FileNotFoundError
            files[name] = path.read_text(encoding='utf-8').splitlines()
        except (OSError, UnicodeError):
            errors.append(f'{name} 无法读取')
    # Match actual rules. A stale .PHONY declaration does not define a recipe.
    rules = {m[1] for line in files.get('Makefile', [])
             if (m := re.match(r'^([\w-]+)\s*:(?!=)', line))}
    # Only expand the project's shared unittest command, never evaluate Make.
    suite = next((m[1] for line in files.get('Makefile', [])
                  if (m := re.match(r'^PYTHON_TESTS\s*:?=\s*(.*)', line))), '')
    modules = {p.name for p in (ROOT/'tests').glob('*.py') if local(p) and p.is_file()}
    pending = rules.intersection({'test', 'test-mqtt'})
    for name, lines in files.items():
        target = None
        for number, line in enumerate(lines, 1):
            where = f'{name}:{number}'
            if name == 'Makefile':
                if not line.strip() or line.lstrip().startswith('#'):
                    continue
                if not line.startswith('\t'):
                    target = line.partition(':')[0].strip()
                    continue
                commands = [line.replace('$(PYTHON_TESTS)', suite)]
            else:
                for link in re.findall(r'\]\((<[^>]+>|[^)\s]+)\)', line):
                    ref = link.strip('<')
                    if re.match(r'^(?:https?://|mailto:|#)', ref, re.I):
                        continue
                    file = unquote(re.split('[?#]', ref, 1)[0])
                    if Path(file).is_absolute() or not local((ROOT/name).parent/file):
                        errors.append(f'{where} 无效本地链接 {file}')
                commands = re.findall(r'`([^`]+)`', line) or [line]
            for command in commands:
                for goal in re.findall(r'(?:^|\s)make\s+([\w-]+)', command):
                    if goal not in rules:
                        errors.append(f'{where} 未定义 make 目标 {goal}')
                try:
                    full = target in ('test', 'test-mqtt') and '-m unittest discover' in command
                    if full and re.search(r'(?:^|\s)-s tests(?:\s|$)', command):
                        pending.discard(target)
                    for entry in missing_entries(command, modules, full):
                        errors.append(f'{where} Python 入口缺失或漏选 {entry}')
                except (ValueError, IndexError):
                    errors.append(f'{where} 无法解析 Python 命令')
    for target in sorted(pending):
        errors.append(f'Makefile {target} 缺少针对 tests 目录的 unittest 自动发现命令')
    if errors:
        print(*errors, sep='\n', file=sys.stderr)
        return 1
    print(f'指引检查通过，已核对 {len(GUIDES)} 份文档的本地路径、Make 目标及 Python 入口。')
    return 0


if __name__ == '__main__':
    sys.exit(main())
