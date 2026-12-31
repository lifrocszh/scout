"""`make helm-lint` must fail when any chart variant fails, not only the last one.

Stub `helm` and `kubeconform` stand in for the real tools, so this needs neither.
"""

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Renders its own arguments, so that kubeconform can tell the variants apart.
HELM = """#!/bin/sh
[ "$1" = template ] || exit 0
echo "# $*"
case "$*" in *"${HELM_FAILS_ON:-nothing}"*) exit 1 ;; esac
"""
KUBECONFORM = """#!/bin/sh
rendered=$(cat)
echo "checked: $rendered"
case "$rendered" in *"${INVALID:-nothing}"*) exit 1 ;; esac
"""


class HelmLintTest(unittest.TestCase):
    def lint(self, **environment):
        with tempfile.TemporaryDirectory() as directory:
            for name, script in (("helm", HELM), ("kubeconform", KUBECONFORM)):
                tool = Path(directory, name)
                tool.write_text(script)
                tool.chmod(0o755)
            path = f"{directory}:{os.environ['PATH']}"
            return subprocess.run(
                ["make", "--no-print-directory", "helm-lint"],
                cwd=ROOT,
                env={**os.environ, "PATH": path, **environment},
                capture_output=True,
                text=True,
            )

    def test_passes_when_every_variant_is_valid(self):
        result = self.lint()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.count("checked: "), 3)

    def test_fails_on_an_invalid_variant_that_is_not_the_last(self):
        result = self.lint(INVALID="fixture.mode=synthetic")
        self.assertNotEqual(result.returncode, 0, result.stdout)

    def test_fails_when_a_variant_does_not_render(self):
        for variant in ("fixture.mode=synthetic", "kafka.enabled=true"):
            with self.subTest(variant):
                result = self.lint(HELM_FAILS_ON=variant)
                self.assertNotEqual(result.returncode, 0, result.stdout)


if __name__ == "__main__":
    unittest.main()
