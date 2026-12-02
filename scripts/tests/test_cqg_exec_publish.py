import os
from pathlib import Path
import subprocess
import tempfile
import unittest


SCRIPTS = Path(__file__).resolve().parents[1]


class CqgPublishTests(unittest.TestCase):
    def test_listing_backend_and_artifacts(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            checkout = root / "checkout"
            release = checkout / "target/release"
            release.mkdir(parents=True)
            (checkout / "scripts").symlink_to(SCRIPTS, target_is_directory=True)
            programs = ("exec-pre-trade", "trade_signal", "cqg_account_monitor", "cqg_md",
                        "viz_server", "trade_engine", "persist_manager")
            for name in programs:
                (release / name).write_text(name)

            remote = root / "remote"
            target = remote / "cqg_exec_test01"
            target.mkdir(parents=True)
            shims = root / "bin"
            shims.mkdir()
            def stub(name, body):
                path = shims / name
                path.write_text("#!/usr/bin/env bash\nset -eu\n" + body)
                path.chmod(0o755)

            stub("ssh", r"""
while [[ "$1" == -o ]]; do shift 2; done
[[ "$1" == cqg-fixture ]]; shift
if [[ "$1" == 'printf "%s\n" "$HOME"' ]]; then echo "$CQG_FIXTURE_REMOTE"
elif [[ $# == 1 ]]; then exec bash -c "$1"
else exec "$@"
fi
""")
            stub("scp", r"""
while [[ "$1" == -o ]]; do shift 2; done
destination="${!#}"
[[ "$destination" == "cqg-fixture:$CQG_FIXTURE_REMOTE/"* ]]
cp -- "${@:1:$#-1}" "${destination#cqg-fixture:}"
""")
            stub("ps", "exit 0\n")
            env = {"PATH": f"{shims}{os.pathsep}{os.environ['PATH']}",
                   "CQG_FIXTURE_REMOTE": str(remote), "HOME": os.environ["HOME"]}
            def publish(venue, *options):
                return subprocess.run(["bash", checkout / "scripts/publish-exec.sh",
                    "--env-name", target.name, "--host", "cqg-fixture",
                    "--venue", venue, *options], env=env, capture_output=True, text=True)

            def configure(venue, backend):
                (target / "env.sh").write_text(
                    f"export EXEC_VENUE={venue}\nexport IPC_NAMESPACE={target.name}\n"
                    f"export TRADE_ENGINE_EXEC_BACKEND_MAP=cqg={backend}\n")

            for venue in ("cme-futures", "cbot-futures", "nymex-futures", "comex-futures"):
                configure(venue, "native")
                result = publish(venue, "--check-only")
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertFalse((target / "cqg_md").exists())

            self.assertNotEqual(publish("cme-futures", "--check-only").returncode, 0)
            self.assertNotEqual(publish("binance-futures", "--check-only").returncode, 0)
            self.assertNotEqual(publish("", "--check-only").returncode, 0)
            configure("comex-futures", "ltp")
            self.assertNotEqual(publish("comex-futures", "--check-only").returncode, 0)
            configure("comex-futures", "native")
            result = publish("comex-futures", "--skip-build")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual((target / "account_monitor").read_text(), "cqg_account_monitor")
            self.assertEqual((target / "cqg_md").read_text(), "cqg_md")
