#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for name in fair_cross_viz fair_cross_state; do
    if [[ -f "$HOME/.pmdaemon/$name.json" ]]; then
        grep -Fq "$PWD/scripts/run.sh" "$HOME/.pmdaemon/$name.json" || exit 1
        pmdaemon delete "$name"
    fi
done

# Supervisor 可能只删除记录而保留子进程。只停止本目录两个只读入口。
# 使用 pidfd 绑定进程身份，避免误停同机其他 pre_trade 实例或复用后的 PID。
python3 - <<'PY'
import os
import select
import signal
from pathlib import Path

root = Path.cwd()
specs = {
    root / 'fair_cross_viz': [b'--account-state', b'run/accounts.json'],
    root / 'pre_trade': [b'--fair-cross', b'observe', b'--snapshot', b'run/accounts.json'],
}
for task in Path('/proc').iterdir():
    if not task.name.isdigit():
        continue
    try:
        if task.stat().st_uid != os.getuid() or (task / 'comm').read_text(errors='replace').strip() not in ('pre_trade', 'fair_cross_viz'):
            continue
        fd = os.pidfd_open(int(task.name))
        try:
            args = specs.get((task / 'exe').readlink())
            if not args or (task / 'cwd').readlink() != root:
                continue
            if (task / 'cmdline').read_bytes().split(b'\0')[1:1+len(args)] != args:
                raise SystemExit('unexpected command, leaving process alone')
            signal.pidfd_send_signal(fd, signal.SIGTERM)
            wait = select.poll()
            wait.register(fd, select.POLLIN)
            if not wait.poll(5000):
                raise SystemExit(f'pid {task.name} still active')
            print(f'stopped verified observer PID {task.name}')
        finally:
            os.close(fd)
    except (ProcessLookupError, FileNotFoundError):
        pass
PY
