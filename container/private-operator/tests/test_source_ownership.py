from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


BASE_IMAGE = "scholarchain@sha256:729d7286bba8f3b21d21e619921bf7eae1b312c9a80144648090a1cded397ff8"
SOURCE_ROOT = Path("/opt/scholarchain/source")


@unittest.skipUnless(os.environ.get("OPERATOR_OWNERSHIP_FIXTURE") == "1",
                     "set OPERATOR_OWNERSHIP_FIXTURE=1 for the bounded pinned-base Docker regression")
class SourceDirectoryOwnershipDockerTests(unittest.TestCase):
    """Exercise WORKDIR/COPY ownership on the exact local app base, with no network."""

    def test_copy_chown_is_followed_by_narrow_root_chown_in_both_stages(self):
        candidate_dockerfile = Path(__file__).resolve().parents[1] / "Dockerfile"
        recipe = candidate_dockerfile.read_text(encoding="utf-8")
        offline, runtime = recipe.split("FROM ${PRIVATE_OPERATOR_BASE_IMAGE} AS private_operator", 1)
        self.assertLess(offline.index("COPY --chown=10001:10001 source/ /opt/scholarchain/source/"),
                        offline.index("RUN chown 10001:10001 /opt/scholarchain/source"))
        self.assertLess(runtime.index("COPY --from=offline_verify --chown=10001:10001 "
                                      "/opt/scholarchain/source/ /opt/scholarchain/source/"),
                        runtime.index("RUN chown 10001:10001 /opt/scholarchain/source"))

        buildx = Path(os.environ["OPERATOR_BUILD_X"]).resolve(strict=True)
        docker_config = Path(os.environ["DOCKER_CONFIG"]).resolve(strict=True)
        git_binary = Path(os.environ["OPERATOR_GIT_BINARY"]).resolve(strict=True)
        base_image = os.environ.get("OPERATOR_BASE_IMAGE", BASE_IMAGE)
        tag = "scholarchain:operator-source-owner-regression-20261126"

        with tempfile.TemporaryDirectory(prefix="operator-owner-", dir=os.environ["OPERATOR_TEST_TMP"]) as tmp:
            context = Path(tmp)
            source = context / "source"
            source.mkdir()
            (source / "marker.txt").write_text("fixture\n", encoding="utf-8")
            git_exe = shutil.which("git")
            if not git_exe:
                self.fail("host git required only to create the synthetic local repository")
            git_env = {
                "PATH": os.environ.get("PATH", ""),
                "GIT_CONFIG_NOSYSTEM": "1",
                "GIT_CONFIG_GLOBAL": os.devnull,
                "GIT_AUTHOR_NAME": "Ownership Fixture",
                "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
                "GIT_COMMITTER_NAME": "Ownership Fixture",
                "GIT_COMMITTER_EMAIL": "fixture@example.invalid",
                "GIT_TERMINAL_PROMPT": "0",
            }
            subprocess.run([git_exe, "-C", str(source), "init", "-q"], check=True,
                           env=git_env, stdin=subprocess.DEVNULL, timeout=10)
            subprocess.run([git_exe, "-C", str(source), "add", "marker.txt"], check=True,
                           env=git_env, stdin=subprocess.DEVNULL, timeout=10)
            subprocess.run([git_exe, "-C", str(source), "commit", "-qm", "synthetic ownership fixture"],
                           check=True, env=git_env, stdin=subprocess.DEVNULL, timeout=10)
            shutil.copy2(git_binary, context / "git")

            dockerfile = f'''FROM {base_image} AS offline_verify
USER root
WORKDIR {SOURCE_ROOT.as_posix()}
COPY --chown=10001:10001 source/ {SOURCE_ROOT.as_posix()}/
COPY --chown=10001:10001 git /opt/operator-tools/git
RUN test "$(stat -c %u:%g {SOURCE_ROOT.as_posix()})" = "0:0" \\
 && test "$(stat -c %u:%g {SOURCE_ROOT.as_posix()}/.git)" = "10001:10001" \\
 && chown 10001:10001 {SOURCE_ROOT.as_posix()}
USER 10001:10001
RUN test "$(stat -c %u:%g {SOURCE_ROOT.as_posix()})" = "10001:10001" \\
 && test "$(/opt/operator-tools/git -C {SOURCE_ROOT.as_posix()} rev-parse --verify HEAD)" \\
      = "$(cat {SOURCE_ROOT.as_posix()}/.git/HEAD | sed 's|ref: refs/heads/||' | xargs -I{{}} cat {SOURCE_ROOT.as_posix()}/.git/refs/heads/{{}})" \\
 && test -z "$(/opt/operator-tools/git -C {SOURCE_ROOT.as_posix()} status --porcelain --untracked-files=normal)"
FROM {base_image} AS private_operator
USER root
WORKDIR {SOURCE_ROOT.as_posix()}
COPY --from=offline_verify --chown=10001:10001 {SOURCE_ROOT.as_posix()}/ {SOURCE_ROOT.as_posix()}/
COPY --from=offline_verify --chown=10001:10001 /opt/operator-tools/git /opt/operator-tools/git
RUN test "$(stat -c %u:%g {SOURCE_ROOT.as_posix()})" = "0:0" \\
 && test "$(stat -c %u:%g {SOURCE_ROOT.as_posix()}/.git)" = "10001:10001" \\
 && chown 10001:10001 {SOURCE_ROOT.as_posix()}
USER 10001:10001
RUN test "$(stat -c %u:%g {SOURCE_ROOT.as_posix()})" = "10001:10001" \\
 && test -n "$(/opt/operator-tools/git -C {SOURCE_ROOT.as_posix()} rev-parse --verify HEAD)" \\
 && test -z "$(/opt/operator-tools/git -C {SOURCE_ROOT.as_posix()} status --porcelain --untracked-files=normal)"
'''
            (context / "Dockerfile").write_text(dockerfile, encoding="utf-8", newline="\n")
            env = {
                "PATH": os.environ.get("PATH", ""),
                "SystemRoot": os.environ.get("SystemRoot", r"C:\Windows"),
                "DOCKER_CONFIG": str(docker_config),
                "DOCKER_HOST": os.environ.get("DOCKER_HOST", "npipe:////./pipe/docker_engine"),
                "DOCKER_BUILDKIT": "1",
                "GIT_CONFIG_NOSYSTEM": "1",
                "GIT_CONFIG_GLOBAL": os.devnull,
            }
            cmd = [str(buildx), "build", "--builder", "default", "--network=none", "--pull=false",
                   "--no-cache", "--platform=linux/amd64", "--load", "--progress=plain",
                   "--tag", tag, "--file", str(context / "Dockerfile"), str(context)]
            try:
                built = subprocess.run(cmd, check=False, env=env, stdin=subprocess.DEVNULL,
                                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                       text=True, timeout=180)
                if os.environ.get("OPERATOR_OWNERSHIP_BUILD_LOG"):
                    Path(os.environ["OPERATOR_OWNERSHIP_BUILD_LOG"]).write_text(
                        built.stdout, encoding="utf-8", newline="\n")
                self.assertEqual(built.returncode, 0, built.stdout[-12000:])
            finally:
                # Remove only this exact task-owned fixture tag, if it was loaded.
                subprocess.run(["docker", "image", "rm", tag], check=False, env=env,
                               stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, timeout=20)


if __name__ == "__main__":
    unittest.main()
