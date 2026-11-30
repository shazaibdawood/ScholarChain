"""Pinned Windows process environment and executable identity for Phase 12."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path

BINARIES = {
    "python": (r"C:\Program Files\Python314\python.exe", "03168c01b7b7491423350e82c26fee71f35b43694d1319d3c668bda6903a0c38"),
    "git": (r"C:\Program Files\Git\cmd\git.exe", "7b7971dd13f0c3a284e538601f2f9770b3a87dfaccb5fb52d68141c67ed22364"),
    "terraform": (r"C:\Users\shaza\Tools\Terraform\1.17.0\terraform.exe", "ea648bfb3d3db4a331e66ecb4cddeb2c5c250e9dc3886fc49ba136de56fefa68"),
    "aws": (r"C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2\aws.exe", "a7396ba231e73fa9f3126486154301d15a1128780bc8cf27a7823658279a5b8d"),
    "taskkill": (r"C:\Windows\System32\taskkill.exe", "1249717315fc8f4d2df17d5db9da0444795fdb9fb83dfb1f763c3f39282244f7"),
}


def sha(path: Path) -> str:
    if path.is_symlink() or not path.is_file():
        raise OSError("pinned Windows file is missing or unsafe")
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def windows_env(profile: str, region: str, tf_data: str) -> dict[str, str]:
    """Keep the previously reviewed native Windows environment behavior."""
    env = {}
    for name in ("SystemRoot", "WINDIR", "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "APPDATA", "LOCALAPPDATA"):
        value = os.environ.get(name)
        if value:
            env[name] = value
    env.update({
        "PATH": r"C:\Windows\System32;C:\Program Files\Python314;C:\Users\shaza\AppData\Local\Programs\Amazon\AWSCLIV2;C:\Users\shaza\Tools\Terraform\1.17.0",
        "AWS_PROFILE": profile, "AWS_REGION": region, "AWS_DEFAULT_REGION": region,
        "AWS_EC2_METADATA_DISABLED": "true", "AWS_SDK_LOAD_CONFIG": "1",
        "AWS_MAX_ATTEMPTS": "1", "AWS_RETRY_MODE": "standard", "AWS_PAGER": "",
        "AWS_CLI_AUTO_PROMPT": "off", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true", "TF_DATA_DIR": tf_data,
        "CHECKPOINT_DISABLE": "1",
        "TF_WORKSPACE": "default", "TF_IN_AUTOMATION": "1", "TF_CLI_CONFIG_FILE": "NUL",
    })
    return env
