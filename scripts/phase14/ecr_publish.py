"""Offline-first, future-gated ECR publisher proposal. No cloud calls at import."""
from __future__ import annotations

import argparse
import atexit
import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

ROLES = ("query", "graph", "vector", "ranking", "synthesis", "verification", "worker")
SCHEMA = "scholarchain.ecr-publication.v9"
LOADER_SCHEMA = "scholarchain.ecr-publication.v10"
APP_ONLY_SCHEMA = "scholarchain.ecr-publication.app-only-plan31.v1"
APP_ONLY_MODE = "PLAN31_APP_ONLY_NATIVE_BEDROCK_TITAN_V2_512"
APPROVAL_SCHEMA = "scholarchain.ecr-publication-approval.v9"
HISTORICAL_BASE_COMMIT = "2c4611f24ebf9865c0239246a31957b91c60d270"
TASK_EVIDENCE_REL = Path("target/runtime-activation-successor-20261124-02")
LEGACY_IMAGE_ID = "sha256:33611cd0cae88b499654f52f7d038cc283fa8cf9678e93364d7596f53562dc8c"
LEGACY_PLATFORM_DIGEST = "sha256:92878ec9442620235656e1ab9142af46973b34ff006850c871c5a3c7b7b7e58e"
LEGACY_COMMIT = "8780c115d5ac27563ab692809d8c61dc77ed337c"
LEGACY_MANIFEST_SHA256 = "1a91b715d56e5f386179da39769d24d7d9828f01d1ac958c52bd0e63b1712f2f"
LEGACY_CONTENT_SHA256 = "10636abc804654702fca5a6771b9273684084869dbf0bc3ae753432d89d9eef4"
NATIVE_PROFILE = "direct-us-east-2-titan-v2-float-l2-512"
PUBLISHER_PROFILE = "scholarchain-readiness"
NATIVE_MODEL_ID = "amazon.titan-embed-text-v2:0"
NATIVE_DESCRIPTOR_SHA256 = "32b4614118e3cde71ee68b9bbf4f77e6f6ef9f5ab6a1d9a3df00f8a3ecbc427f"
NATIVE_DESCRIPTOR = {"modelId":"amazon.titan-embed-text-v2:0","profile":"direct-us-east-2-titan-v2-float-l2-512","provider":"amazon-bedrock","request":{"dimensions":512,"implicitEmbeddingType":"float","normalize":True},"response":"embedding-float-array","schema":"scholarchain.embedding-provider-descriptor.v1","transport":"bedrock-runtime-InvokeModel"}
QUALIFICATION_SCHEMA = "scholarchain.production-image-qualification.v1"
OPERATOR_QUALIFICATION_SCHEMA = "scholarchain.private-operator-image-qualification.v1"
OPERATOR_RUNTIME_MANIFEST_SHA256 = "638c43d45455928a9bbdf8567639c5b61c0da9578e9aa43ecc2c44f7469f6be2"
OPERATOR_RUNTIME_CONTENT_SHA256 = "2ee24d72105db9cb0dce98eb776dbd220702ef118348b4ede3397a1442a24017"
SDK_RESOLVER_POINTER = Path(r"C:\s6lc261114\target\phase15-cost-model-readiness-20261125-01\PUBLISHER-SDK-RESOLVER-SOURCE-POINTER.actual.json")
SDK_RESOLVER_POINTER_SHA256 = "11eba276af60e532cc22db89e0d559671ec1d0dad8de067d09cb9a2bdf0df822"
WINDOWS_CONTEXT_RELATIVE = Path("scripts/phase12/windows-runtime-context.py")
WINDOWS_CONTEXT_SHA256 = "e4f483fe4217f426190206d3121870d8a981d52fce14d3e9373a3f8a6063bf19"
OFFICIAL_ECR_CACHE_FACTS_PATH = Path(r"C:\s6lc261114\target\phase15-cost-model-readiness-20261125-01\ECR-HELPER-CACHE-PRIMARY-DOC-FACTS.actual.md")
OFFICIAL_ECR_CACHE_FACTS_SHA256 = "6f479af0b985077a7bc2c7511189c05062f09e9a15b4607503a201763f9e5158"
OPERATOR_RUNTIME_FILES = {"scripts/phase14/operations.py":"3c595cd9210f69660868d96d22a83fdadeae6baf875670915e87c8e76145680a", "scripts/phase14/private_linux.py":"b35146b4376c8214bfcdeaf774599eabae5ea372770047020c29cda42fc62e86", "scripts/phase14/private_operator_launch.py":"96ab6c59290aaf3ca855e46095db3e731d931c13c8beebdce24359406a51d141", "scripts/phase14/private_operator_worker.py":"4031bb08e74aa9784c86ce9f29a2bbfce4525b65269dc4f45eccd31b2e2824b6"}
OPERATOR_RUNTIME_V3_MANIFEST_SHA256 = "60dc7c4ce46765940c8b40c68a8744587d1aef2c0c0174cc3a4903f82cfeb376"
OPERATOR_RUNTIME_V3_CONTENT_SHA256 = "844ee34909fff78bb17c8f27dac985455345751fcede9927e6bcb85f824d5dff"
OPERATOR_RUNTIME_V3_FILES = {
    "scripts/phase14/operations.py": ("phase14Operator", "d4e1df4bb41c397703be87b3c0638539da14458e6442c280670f688b3322bb53"),
    "scripts/phase14/private_linux.py": ("phase14Operator", "b35146b4376c8214bfcdeaf774599eabae5ea372770047020c29cda42fc62e86"),
    "scripts/phase14/private_operator_launch.py": ("phase14Operator", "96ab6c59290aaf3ca855e46095db3e731d931c13c8beebdce24359406a51d141"),
    "scripts/phase14/private_operator_worker.py": ("phase14Operator", "4031bb08e74aa9784c86ce9f29a2bbfce4525b65269dc4f45eccd31b2e2824b6"),
    "scripts/phase14/exact_artifact_request.py": ("phase14Operator", "35209d1ad0733bdbad175831eae7bee61e0f72cdd41fc611fd98246ab0364e04"),
    "experiments/phase15/__init__.py": ("phase15Runtime", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"),
    "experiments/phase15/live_runner.py": ("phase15Runtime", "85d5c4a4a382b58f392405cc99df620cf6942b58a3d3e7afadc3b9dcbddde179"),
    "experiments/phase15/native_batch_archive.py": ("phase15Runtime", "1c9a11bd41038a428baf1f69449a2b8339a90e68c9591e4d99f586a81429f7e6"),
    "scripts/phase12/native_batch_receipt.py": ("phase15Runtime", "ec7292d92961308a9e0137f5719f8c5dbab8074b2b15eac2e9d69b2677030b5c"),
    "scripts/phase12/batch_execution.py": ("phase15Runtime", "42f587803f7283ea7330804316899f7edf08a0cc79da9a04187fafac4662977a"),
}
OPERATOR_RUNTIME_V3_APP_BASE = {"kind":"qualified-application-base", "sourceRevision":"8edcd46c5dde47e29226bbf38a9de9515f5ffea1", "qualificationStatus":"QUALIFIED", "imageIndexDigest":"729d7286bba8f3b21d21e619921bf7eae1b312c9a80144648090a1cded397ff8", "imagePlatformDigest":"dd9596a3911a34ab35caec1a71ae7d4e8be11165b5bfa3a2a66f4bc493c73bd0", "jarSha256":"f2864aaeff69f171f4ffdbd46965c9f89485beca96f3cc0ff57ba8949c3a3baf", "baseRunnerSha256":"f244f434778823f6c8785855a53ad4e82ff3cfb1310f3b8264d7ffd3a77e672c"}
OPERATOR_RUNTIME_V3_SOURCE_KINDS = {"phase14Operator":"request.privateOperatorSourceCommit", "phase15Runtime":"request.source.commit"}
HEX = re.compile(r"[0-9a-f]{64}\Z")
PRIVATE_LOADER_SOURCE_COMMIT = "f9e969fec02047b9bafccfe0718f57f0f97b9f6a"
PRIVATE_LOADER_BASE_APP_COMMIT = "8edcd46c5dde47e29226bbf38a9de9515f5ffea1"
PRIVATE_LOADER_BASE_APP_INDEX = "sha256:729d7286bba8f3b21d21e619921bf7eae1b312c9a80144648090a1cded397ff8"
PRIVATE_LOADER_INDEX = "sha256:422e651dfb9bb5f70dba48d14586f06d214a8184f119c8f479358cfb67ff2990"
PRIVATE_LOADER_LEAF = "sha256:1211d1708e689cbc69030b0992d5c50929f6108a23812895c44cec1dd938bc52"
PRIVATE_LOADER_JAR = "481376ab4449801a0f98da94b30328a32dfb8f8f50678e8dc841ed1f924808b8"
PRIVATE_LOADER_ENTRYPOINT = "476d533f08d2525107bd38e4074c3b77ae539b8885c320cf71b9bd289087cbe3"
PRIVATE_LOADER_CLASSPATH = "1e4dd037bc529c29cfe7ed365db74457b32fe7f622c6bb414b7ccc5b95058884"
PRIVATE_LOADER_FREEZE_SHA256 = "05d3b923bdac04773f3197a73a07de1eba884938d665daa608d0e7a6d5af722d"
PRIVATE_LOADER_REVIEW_SHA256 = "cd5208b88f5f168adafa2d37706a22793f3d57e2abeb6fafd0601fdb83a30122"
PRIVATE_LOADER_ASSOCIATION_SHA256 = "4f7b577f04d88b08bd57c52a0fb8f8dcf41dd137cc712fc2be32ef6cb3b89604"
PRIVATE_LOADER_FILES = {
    "modules/storage/src/awsContract/scala/edu/uic/scholarchain/storage/PublishedStorageLoaderMain.scala": "daa5fa8e2b5443f46cca263ad534918bbb752e8dc365b7684e8ddac915753f52",
    "modules/storage/src/awsContract/scala/edu/uic/scholarchain/storage/NeptuneStorageBatchPlanner.scala": "5cfe1a890da6c5f9d27cb85db07a0c344b91ec23757c0339a6878259f4a020ea",
    "modules/storage/src/main/scala/edu/uic/scholarchain/storage/Phase7ConsumerPlan.scala": "f78fd88c289a8bced21da847bc6a4847b3aa4b6f983e357d7794ba00c01c8a7d",
}
PRIVATE_LOADER_FREEZE_PATH = Path(r"C:\s6lc261114\target\coordinator-private-loader-build-20261125-03\FREEZE-MANIFEST.json")
PRIVATE_LOADER_REVIEW_PATH = Path(r"C:\s6lc261114\target\runtime-activation-successor-20261124-02\next-preflight\PRIVATE-LOADER03-ARTIFACT-REVIEW-CLOSURE.actual.json")
PRIVATE_LOADER_ASSOCIATION_PATH = Path(r"C:\s6lc261114\target\coordinator-private-loader-build-20261125-03\evidence\source-commit-association.json")


class Refuse(ValueError):
    pass


def sha(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def parse_ecr_helper_version_banner(stdout_bytes: bytes, *, expected_version: str,
                                    expected_commit: str) -> tuple[str, str]:
    """Parse the helper's exact three-line upstream `-v` banner, without normalization."""
    if type(stdout_bytes) is not bytes or not stdout_bytes or len(stdout_bytes) > 4096:
        raise Refuse("credential_helper_version_stdout_size")
    try:
        lines = stdout_bytes.decode("utf-8").splitlines()
    except UnicodeDecodeError:
        raise Refuse("credential_helper_version_stdout_encoding") from None
    if len(lines) != 3 or lines[0] != "amazon-ecr-credential-helper":
        raise Refuse("credential_helper_version_banner_shape")
    version_match = re.fullmatch(r"Version: {4}(v?[0-9]+\.[0-9]+\.[0-9]+(?:[-+][A-Za-z0-9.-]+)?)", lines[1])
    commit_match = re.fullmatch(r"Git commit: ([0-9a-f]{40})", lines[2])
    normalized_expected = expected_version.removeprefix("v")
    if not version_match or version_match.group(1).removeprefix("v") != normalized_expected:
        raise Refuse("credential_helper_version_stdout_mismatch")
    if not commit_match or commit_match.group(1) != expected_commit:
        raise Refuse("credential_helper_version_commit_mismatch")
    return version_match.group(1).removeprefix("v"), commit_match.group(1)


def load(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def _new_windows_job():
    import ctypes
    from ctypes import wintypes
    class BasicLimit(ctypes.Structure):
        _fields_ = [("PerProcessUserTimeLimit",ctypes.c_longlong),("PerJobUserTimeLimit",ctypes.c_longlong),("LimitFlags",wintypes.DWORD),("MinimumWorkingSetSize",ctypes.c_size_t),("MaximumWorkingSetSize",ctypes.c_size_t),("ActiveProcessLimit",wintypes.DWORD),("Affinity",ctypes.c_size_t),("PriorityClass",wintypes.DWORD),("SchedulingClass",wintypes.DWORD)]
    class IoCounters(ctypes.Structure):
        _fields_ = [(n,ctypes.c_ulonglong) for n in ("ReadOperationCount","WriteOperationCount","OtherOperationCount","ReadTransferCount","WriteTransferCount","OtherTransferCount")]
    class ExtendedLimit(ctypes.Structure):
        _fields_ = [("BasicLimitInformation",BasicLimit),("IoInfo",IoCounters),("ProcessMemoryLimit",ctypes.c_size_t),("JobMemoryLimit",ctypes.c_size_t),("PeakProcessMemoryUsed",ctypes.c_size_t),("PeakJobMemoryUsed",ctypes.c_size_t)]
    kernel=ctypes.WinDLL("kernel32",use_last_error=True)
    kernel.CreateJobObjectW.argtypes=[wintypes.LPVOID,wintypes.LPCWSTR]; kernel.CreateJobObjectW.restype=wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes=[wintypes.HANDLE,ctypes.c_int,wintypes.LPVOID,wintypes.DWORD]; kernel.SetInformationJobObject.restype=wintypes.BOOL
    kernel.AssignProcessToJobObject.argtypes=[wintypes.HANDLE,wintypes.HANDLE]; kernel.AssignProcessToJobObject.restype=wintypes.BOOL
    kernel.TerminateJobObject.argtypes=[wintypes.HANDLE,wintypes.UINT]; kernel.TerminateJobObject.restype=wintypes.BOOL
    kernel.CloseHandle.argtypes=[wintypes.HANDLE]; kernel.CloseHandle.restype=wintypes.BOOL
    job=kernel.CreateJobObjectW(None,None)
    if not job: raise Refuse("windows_job_create_failed")
    info=ExtendedLimit(); info.BasicLimitInformation.LimitFlags=0x00002000
    if not kernel.SetInformationJobObject(job,9,ctypes.byref(info),ctypes.sizeof(info)):
        kernel.CloseHandle(job); raise Refuse("windows_job_configure_failed")
    return kernel,job


def _terminate_owned(proc, job=None, kernel=None):
    os=__import__("os")
    if job is not None and kernel is not None:
        try: kernel.TerminateJobObject(job,125)
        except Exception: pass
    elif os.name != "nt":
        try: os.killpg(proc.pid,9)
        except OSError: pass
    if proc.poll() is None:
        try: proc.kill()
        except OSError: pass
        try: proc.wait(timeout=5)
        except subprocess.TimeoutExpired: pass


def _capture(argv, *, env, timeout_seconds, byte_limit, runner=subprocess.run, text=True):
    if runner is not subprocess.run:
        try: p=runner(argv,check=False,capture_output=True,text=text,env=env,timeout=timeout_seconds)
        except subprocess.TimeoutExpired: raise Refuse("process_deadline_exceeded_no_retry")
        out=p.stdout.encode("utf-8") if isinstance(p.stdout,str) else (p.stdout or b"")
        err=p.stderr.encode("utf-8") if isinstance(p.stderr,str) else (p.stderr or b"")
        if len(out)+len(err)>byte_limit: raise Refuse("process_output_limit_no_retry")
        return p
    os=__import__("os"); kernel=job=None; proc=None
    if os.name=="nt": kernel,job=_new_windows_job()
    kwargs={"creationflags":getattr(subprocess,"CREATE_NO_WINDOW",0) | 0x00000004} if os.name=="nt" else {"start_new_session":True}
    try: proc=subprocess.Popen(argv,stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.PIPE,env=env,close_fds=True,**kwargs)
    except OSError as exc:
        if job is not None: kernel.CloseHandle(job)
        raise Refuse("process_start_failed_"+type(exc).__name__)
    out=bytearray(); err=bytearray(); lock=threading.Lock(); overflow=threading.Event(); read_error=threading.Event(); eof=[threading.Event(),threading.Event()]
    readers=[]
    if os.name=="nt":
        import ctypes
        from ctypes import wintypes
        if not kernel.AssignProcessToJobObject(job,wintypes.HANDLE(proc._handle)):
            _terminate_owned(proc,job,kernel); kernel.CloseHandle(job); raise Refuse("windows_job_assign_failed")
        ntdll=ctypes.WinDLL("ntdll",use_last_error=True); resume=ntdll.NtResumeProcess; resume.argtypes=[wintypes.HANDLE]; resume.restype=wintypes.LONG
        if resume(wintypes.HANDLE(proc._handle))!=0:
            _terminate_owned(proc,job,kernel); kernel.CloseHandle(job); raise Refuse("windows_suspended_process_resume_failed")
    def drain(index,pipe,target):
        try:
            while True:
                block=pipe.read1(8192)
                if not block: break
                with lock:
                    room=byte_limit-len(out)-len(err)
                    if room>0: target.extend(block[:room])
                    if len(block)>room: overflow.set()
        except BaseException: read_error.set()
        finally: eof[index].set()
    readers=[threading.Thread(target=drain,args=(0,proc.stdout,out),daemon=True),threading.Thread(target=drain,args=(1,proc.stderr,err),daemon=True)]
    for thread in readers: thread.start()
    deadline=time.monotonic()+timeout_seconds; timed_out=False; terminated=False
    try:
        while proc.poll() is None or not all(event.is_set() for event in eof):
            if overflow.is_set() or read_error.is_set():
                _terminate_owned(proc,job,kernel); terminated=True; break
            remaining=deadline-time.monotonic()
            if remaining<=0:
                timed_out=True; _terminate_owned(proc,job,kernel); terminated=True; break
            time.sleep(min(0.02,remaining))
        try: proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            _terminate_owned(proc,job,kernel); terminated=True
        if terminated and job is not None:
            kernel.CloseHandle(job); job=None
        if terminated:
            for event in eof: event.wait(timeout=2)
        elif job is not None:
            # A normally exited command may have left descendants without pipes.
            kernel.CloseHandle(job); job=None
        for thread in readers: thread.join(timeout=1)
        if any(thread.is_alive() for thread in readers):
            _terminate_owned(proc,job,kernel); terminated=True
            for thread in readers: thread.join(timeout=0.1)
        if timed_out: raise Refuse("process_deadline_exceeded_no_retry")
        if overflow.is_set(): raise Refuse("process_output_limit_no_retry")
        if read_error.is_set() or not all(event.is_set() for event in eof): raise Refuse("process_pipe_cleanup_incomplete_no_retry")
        stdout=bytes(out)
        if text:
            try: stdout=stdout.decode("utf-8")
            except UnicodeDecodeError: raise Refuse("process_stdout_encoding_invalid")
        return type("BoundedResult",(),{"returncode":proc.returncode,"stdout":stdout,"stderr":b""})()
    finally:
        if proc.poll() is None: _terminate_owned(proc,job,kernel)
        if job is not None:
            # KILL_ON_JOB_CLOSE also stops children after a normally exited parent.
            kernel.CloseHandle(job)
        for thread in readers: thread.join(timeout=0.2)
        if proc.poll() is not None and all(not thread.is_alive() for thread in readers):
            for stream in (proc.stdout,proc.stderr):
                try: stream.close()
                except OSError: pass


def _git_result(git_path, root, args, runner):
    os = __import__("os")
    env = {k: v for k, v in os.environ.items() if k in {"PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "COMSPEC"}}
    env["GIT_CONFIG_NOSYSTEM"] = "1"; env["GIT_CONFIG_GLOBAL"] = os.devnull
    env["GIT_NO_LAZY_FETCH"] = "1"; env["GIT_NO_REPLACE_OBJECTS"] = "1"; env["GIT_TERMINAL_PROMPT"] = "0"
    argv = [str(git_path), "--no-optional-locks", "--no-replace-objects", "-c", "protocol.allow=never", "-C", str(root), *args]
    result = _capture(argv, env=env, timeout_seconds=10, byte_limit=65536, runner=runner, text=True)
    if result.returncode: raise Refuse("git_source_check_failed_" + str(result.returncode))
    return result.stdout


def _git_blob_bytes(git_path, root, revision_path, runner):
    os = __import__("os")
    env = {k: v for k, v in os.environ.items() if k in {"PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "COMSPEC"}}
    env["GIT_CONFIG_NOSYSTEM"] = "1"; env["GIT_CONFIG_GLOBAL"] = os.devnull
    env["GIT_NO_LAZY_FETCH"] = "1"; env["GIT_NO_REPLACE_OBJECTS"] = "1"; env["GIT_TERMINAL_PROMPT"] = "0"
    argv = [str(git_path), "--no-optional-locks", "--no-replace-objects", "-c", "protocol.allow=never", "-C", str(root), "cat-file", "blob", revision_path]
    result = _capture(argv, env=env, timeout_seconds=10, byte_limit=262144, runner=runner, text=False)
    if result.returncode or not isinstance(result.stdout, bytes): raise Refuse("git_blob_check_failed")
    return result.stdout


def verify_operator_source(source, git_path, runner=subprocess.run):
    root = Path(source["root"]).resolve()
    logical = source["logicalPath"]
    if Path(logical).is_absolute() or ".." in Path(logical).parts or not re.fullmatch(r"[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_.-]+)*", logical): raise Refuse("operator_source_logical_path")
    workfile = (root / logical).resolve()
    if Path(__file__).resolve() != workfile or sha(workfile) != source["publisherSha256"]: raise Refuse("running_operator_source_path_or_hash_mismatch")
    actual_root = Path(_git_result(git_path, root, ["rev-parse", "--show-toplevel"], runner).strip()).resolve()
    if actual_root != root: raise Refuse("operator_source_root_mismatch")
    commit = _git_result(git_path, root, ["rev-parse", "--verify", "HEAD"], runner).strip()
    tree = _git_result(git_path, root, ["rev-parse", "HEAD^{tree}"], runner).strip()
    dirty = _git_result(git_path, root, ["status", "--porcelain", "--untracked-files=normal"], runner).strip()
    if commit != source["commit"] or tree != source["tree"] or dirty or source["clean"] is not True: raise Refuse("operator_source_not_exact_clean")
    blob = _git_blob_bytes(git_path, root, commit + ":" + logical, runner)
    blob_hash = hashlib.sha256(blob).hexdigest()
    if blob_hash != source["publisherSha256"] or sha(workfile) != source["publisherSha256"]: raise Refuse("operator_source_blob_or_worktree_hash_mismatch")
    return {"commit": commit, "tree": tree, "clean": True, "logicalPath": logical, "publisherSha256": blob_hash, "baseCommit": source["baseCommit"]}


def _verify_coordinator_evidence(qualification, evidence_root, kind):
    for stem in ("productionProbe", "restrictedReview", "request", "decision"):
        path_value=qualification.get(stem + "Path"); digest=qualification.get(stem + "Sha256")
        if not isinstance(path_value,str) or not isinstance(digest,str) or not HEX.fullmatch(digest): raise Refuse(kind + "_coordinator_qualification_" + stem + "_binding")
        original_path=Path(path_value)
        if original_path.is_symlink(): raise Refuse(kind + "_coordinator_qualification_" + stem + "_evidence_symlink")
        path=original_path.resolve()
        if not path.is_relative_to(evidence_root) or not path.is_file() or sha(path) != digest: raise Refuse(kind + "_coordinator_qualification_" + stem + "_evidence_hash")
    if qualification["requestSha256"] != qualification["requestSha256"].lower(): raise Refuse(kind + "_coordinator_qualification_request_hash")
    try:
        decision=load(Path(qualification["decisionPath"]))
    except (OSError, ValueError): raise Refuse(kind + "_coordinator_qualification_decision_read")
    required_decision={"status":"COORDINATOR_ACCEPTED_QUALIFIED_UNDER_HUMAN_STANDING_AUTHORIZATION","authorityBasis":qualification["authorityBasis"],"requestSha256":qualification["requestSha256"],"sourceManifestSha256":qualification["sourceManifestSha256"],"sourceCommit":qualification["sourceCommit"],"candidateContentSha256":qualification["candidateContentSha256"],"imageIndexDigest":qualification["imageIndexDigest"],"platformLeafDigest":qualification["platformLeafDigest"],"productionProbeSha256":qualification["productionProbeSha256"],"restrictedReviewSha256":qualification["restrictedReviewSha256"],"recordedUtc":qualification["decisionRecordedUtc"],"coordinatorDecisionTimeUtc":qualification["coordinatorDecisionTimeUtc"]}
    if not isinstance(decision,dict) or any(decision.get(k) != v for k,v in required_decision.items()) or qualification.get("acceptedUtc") != decision.get("recordedUtc"): raise Refuse(kind + "_coordinator_qualification_decision_binding")
    for field in ("personalHumanImageApproval","personalHumanExactFutureHashApproval","publicationAuthorized","awsRuntimeOrDeploymentAuthorized","finalPhaseHumanAcceptance"):
        if decision.get(field) is not False: raise Refuse(kind + "_coordinator_decision_scope_" + field)


def _qualification_matches(qualification, release, kind, evidence_root):
    legacy = {"schema", "status", "imageKind", "profile", "sourceManifestSha256", "sourceCommit", "candidateContentSha256", "imageIndexDigest", "platformLeafDigest", "acceptedBy", "acceptedUtc"}
    common = {"imageKind":kind,"sourceManifestSha256":release["sourceManifestSha256"],"sourceCommit":release["sourceCommit"],"candidateContentSha256":release["candidateContentSha256"],"imageIndexDigest":release["imageId"],"platformLeafDigest":release["platformDigest"]}
    if isinstance(qualification, dict) and set(qualification) == legacy and qualification.get("schema") == QUALIFICATION_SCHEMA and qualification.get("status") == "HUMAN_ACCEPTED_QUALIFIED" and all(qualification.get(k) == v for k,v in common.items()) and qualification.get("profile") == release.get("profile", "private-operator") and isinstance(qualification.get("acceptedBy"),str) and qualification["acceptedBy"].strip():
        _utc(qualification.get("acceptedUtc"), kind + "_qualification_accepted")
        return {"mode":"HUMAN_ACCEPTED_QUALIFIED", "qualificationSha256":release["qualificationSha256"]}
    coordinator_fields = {"schema", "status", "imageKind", "profile", "sourceManifestSha256", "sourceCommit", "candidateContentSha256", "imageIndexDigest", "platformLeafDigest", "productionProbePath", "productionProbeSha256", "restrictedReviewPath", "restrictedReviewSha256", "requestPath", "requestSha256", "decisionPath", "decisionSha256", "authorityBasis", "acceptedUtc", "decisionRecordedUtc", "coordinatorDecisionTimeUtc"}
    if not isinstance(qualification,dict) or set(qualification) != coordinator_fields or qualification.get("schema") != "scholarchain.coordinator-image-qualification.v1" or qualification.get("status") != "COORDINATOR_ACCEPTED_QUALIFIED_UNDER_HUMAN_STANDING_AUTHORIZATION" or any(qualification.get(k) != v for k,v in common.items()) or qualification.get("profile") != release.get("profile", "private-operator"):
        raise Refuse(kind + "_qualification_binding")
    _verify_coordinator_evidence(qualification, evidence_root, kind)
    if qualification.get("authorityBasis") != "HUMAN_STANDING_AUTHORIZATION_2026-11-25T17:50:54Z": raise Refuse(kind + "_qualification_authority_basis")
    _utc(qualification.get("acceptedUtc"), kind + "_qualification_accepted")
    return {"mode":qualification["status"], "qualificationSha256":release["qualificationSha256"], "productionProbeSha256":qualification["productionProbeSha256"], "restrictedReviewSha256":qualification["restrictedReviewSha256"], "requestSha256":qualification["requestSha256"]}


def _validate_qualified_release(release, kind, evidence_root):
    keys = {"imageId", "sourceCommit", "candidateContentSha256", "platformDigest", "sourceManifestPath", "sourceManifestSha256", "qualificationPath", "qualificationSha256", "immutableTag"}
    if kind == "app": keys |= {"profile", "modelDescriptor"}
    if not isinstance(release, dict) or set(release) != keys: raise Refuse(kind + "_release_fields")
    for field in ("imageId", "platformDigest"):
        if not isinstance(release[field], str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", release[field]): raise Refuse(kind + "_digest_binding")
    for field in ("sourceCommit",):
        if not isinstance(release[field], str) or not re.fullmatch(r"[0-9a-f]{40}", release[field]): raise Refuse(kind + "_commit_binding")
    for field in ("candidateContentSha256", "sourceManifestSha256", "qualificationSha256"):
        if not isinstance(release[field], str) or not HEX.fullmatch(release[field]): raise Refuse(kind + "_sha_binding")
    if not isinstance(release["immutableTag"], str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", release["immutableTag"]): raise Refuse(kind + "_immutable_tag")
    manifest_path = Path(release["sourceManifestPath"]).resolve()
    qualification_path = Path(release["qualificationPath"]).resolve()
    if not manifest_path.is_file() or sha(manifest_path) != release["sourceManifestSha256"]: raise Refuse(kind + "_source_manifest_hash")
    if not qualification_path.is_file() or sha(qualification_path) != release["qualificationSha256"]: raise Refuse(kind + "_qualification_hash")
    if not qualification_path.is_relative_to(evidence_root): raise Refuse(kind + "_qualification_outside_task_root")
    manifest = load(manifest_path)
    if not isinstance(manifest, dict): raise Refuse(kind + "_source_manifest_shape")
    if manifest.get("sourceCommit") != release["sourceCommit"] or manifest.get("candidateContentSha256") != release["candidateContentSha256"]: raise Refuse(kind + "_source_manifest_provenance")
    image = manifest.get("productionImage" if kind == "app" else "operatorImage", {})
    if image.get("imageId") != release["imageId"]: raise Refuse(kind + "_source_manifest_image")
    labels = image.get("labels", {})
    if labels.get("org.opencontainers.image.revision") != release["sourceCommit"] or labels.get("io.scholarchain.candidate-content-sha256") != release["candidateContentSha256"]: raise Refuse(kind + "_source_manifest_labels")
    qualification = load(qualification_path)
    _qualification_matches(qualification, release, kind, evidence_root)
    if kind == "app":
        if release["profile"] != NATIVE_PROFILE: raise Refuse("native_app_profile_required")
        descriptor = release["modelDescriptor"]
        if not isinstance(descriptor,dict) or set(descriptor) != {"kind","sha256","path","descriptor"} or descriptor.get("kind") != "embedding-provider-descriptor" or descriptor.get("sha256") != NATIVE_DESCRIPTOR_SHA256 or descriptor.get("descriptor") != NATIVE_DESCRIPTOR: raise Refuse("native_embedding_descriptor_mismatch")
        descriptor_original=Path(descriptor["path"])
        if descriptor_original.is_symlink(): raise Refuse("native_embedding_descriptor_symlink")
        descriptor_path=descriptor_original.resolve()
        if not descriptor_path.is_relative_to(evidence_root) or not descriptor_path.is_file() or sha(descriptor_path) != NATIVE_DESCRIPTOR_SHA256 or load(descriptor_path) != NATIVE_DESCRIPTOR: raise Refuse("native_embedding_descriptor_artifact_binding")
    return {"kind":kind,"imageId":release["imageId"],"platformDigest":release["platformDigest"],"sourceCommit":release["sourceCommit"],"candidateContentSha256":release["candidateContentSha256"],"sourceManifestSha256":release["sourceManifestSha256"],"qualificationSha256":release["qualificationSha256"], "qualificationMode":load(Path(release["qualificationPath"]))["status"]}



def verify_operator_runtime_source(release):
    root = Path(release["runtimeSourceRoot"]).resolve()
    expected_manifest = (root / "scripts" / "phase14" / "private_operator_source_manifest.json").resolve()
    manifest_path = Path(release["runtimeSourceManifestPath"]).resolve()
    if manifest_path != expected_manifest or release["runtimeSourceManifestSha256"] != OPERATOR_RUNTIME_MANIFEST_SHA256 or release["runtimeSourceContentSha256"] != OPERATOR_RUNTIME_CONTENT_SHA256: raise Refuse("operator_runtime_manifest_binding")
    if manifest_path.is_symlink() or not manifest_path.is_file() or sha(manifest_path) != OPERATOR_RUNTIME_MANIFEST_SHA256: raise Refuse("operator_runtime_manifest_file_hash")
    manifest = load(manifest_path)
    if not isinstance(manifest, dict) or set(manifest) != {"schema", "files"} or manifest.get("schema") != "scholarchain.private-operator-source-manifest.v1" or not isinstance(manifest.get("files"), list): raise Refuse("operator_runtime_manifest_shape")
    rows = manifest["files"]
    if len(rows) != len(OPERATOR_RUNTIME_FILES): raise Refuse("operator_runtime_manifest_file_set")
    observed = {}
    for row in rows:
        if not isinstance(row, dict) or set(row) != {"path", "sha256"} or row.get("path") not in OPERATOR_RUNTIME_FILES or row["path"] in observed or row.get("sha256") != OPERATOR_RUNTIME_FILES[row["path"]]: raise Refuse("operator_runtime_manifest_row")
        observed[row["path"]] = row["sha256"]
        file_path = root.joinpath(*row["path"].split("/"))
        if not file_path.is_file() or file_path.is_symlink() or file_path.resolve().parent != (root / "scripts" / "phase14").resolve() or sha(file_path) != row["sha256"]: raise Refuse("operator_runtime_source_file_binding")
    if observed != OPERATOR_RUNTIME_FILES: raise Refuse("operator_runtime_manifest_file_set")
    canonical = hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
    if canonical != OPERATOR_RUNTIME_CONTENT_SHA256: raise Refuse("operator_runtime_canonical_content_hash")
    return canonical


def verify_operator_runtime_inventory_v3(release, app_release):
    root=Path(release["runtimeSourceRoot"]).resolve()
    manifest_path=(root/"scripts"/"phase14"/"private_operator_source_manifest.json")
    if manifest_path.is_symlink() or not manifest_path.is_file() or not manifest_path.resolve().is_relative_to(root): raise Refuse("operator_runtime_v3_manifest_path")
    if str(Path(release["runtimeSourceManifestPath"]).resolve())!=str(manifest_path.resolve()) or release["runtimeSourceManifestSha256"]!=OPERATOR_RUNTIME_V3_MANIFEST_SHA256 or release["runtimeSourceContentSha256"]!=OPERATOR_RUNTIME_V3_CONTENT_SHA256: raise Refuse("operator_runtime_v3_manifest_binding")
    raw=manifest_path.read_bytes()
    if len(raw)>65536 or hashlib.sha256(raw).hexdigest()!=OPERATOR_RUNTIME_V3_MANIFEST_SHA256: raise Refuse("operator_runtime_v3_manifest_raw_hash")
    try: manifest=json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError,ValueError): raise Refuse("operator_runtime_v3_manifest_json")
    if not isinstance(manifest,dict) or set(manifest)!={"schema","applicationBase","sourceBindingKinds","files"} or manifest.get("schema")!="scholarchain.private-operator-source-inventory.v3": raise Refuse("operator_runtime_v3_manifest_shape")
    if manifest["applicationBase"]!=OPERATOR_RUNTIME_V3_APP_BASE or manifest["sourceBindingKinds"]!=OPERATOR_RUNTIME_V3_SOURCE_KINDS: raise Refuse("operator_runtime_v3_app_or_source_binding")
    app=manifest["applicationBase"]
    if app_release.get("sourceCommit")!=app["sourceRevision"] or app_release.get("imageId")!="sha256:"+app["imageIndexDigest"] or app_release.get("platformDigest")!="sha256:"+app["imagePlatformDigest"] or app_release.get("profile")!=NATIVE_PROFILE: raise Refuse("operator_runtime_v3_qualified_app_base_mismatch")
    rows=manifest["files"]
    if not isinstance(rows,list) or len(rows)!=10: raise Refuse("operator_runtime_v3_file_set")
    seen=set()
    for row in rows:
        if not isinstance(row,dict) or set(row)!={"path","sourceBinding","sha256"}: raise Refuse("operator_runtime_v3_file_row")
        rel=row["path"]
        expected=OPERATOR_RUNTIME_V3_FILES.get(rel) if isinstance(rel,str) else None
        if expected is None or rel in seen or row["sourceBinding"]!=expected[0] or row["sha256"]!=expected[1]: raise Refuse("operator_runtime_v3_file_path_role_or_hash")
        seen.add(rel)
        file_path=root.joinpath(*rel.split("/"))
        resolved=file_path.resolve()
        if file_path.is_symlink() or not resolved.is_relative_to(root): raise Refuse("operator_runtime_v3_file_path")
        parent=file_path.parent
        while parent!=root:
            if parent.is_symlink(): raise Refuse("operator_runtime_v3_file_parent_symlink")
            parent=parent.parent
        if not file_path.is_file() or file_path.stat().st_size>2_097_152 or sha(file_path)!=expected[1]: raise Refuse("operator_runtime_v3_file_bytes")
    if seen!=set(OPERATOR_RUNTIME_V3_FILES): raise Refuse("operator_runtime_v3_file_set")
    canonical=hashlib.sha256(json.dumps(manifest,sort_keys=True,separators=(",",":")).encode("utf-8")).hexdigest()
    if canonical!=OPERATOR_RUNTIME_V3_CONTENT_SHA256: raise Refuse("operator_runtime_v3_canonical_hash")
    return {"manifest":manifest,"applicationBase":app,"canonicalSha256":canonical}


def _verify_operator_v3_qualification(qualification, release, inventory, evidence_root):
    qfields={"schema","status","profile","imageKind","sourceManifestSha256","sourceContentSha256","sourceCommit","sourceTree","phase15RuntimeSourceRevision","candidateContentSha256","applicationBase","awsCliSha256","gitSha256","baseAppImage","imageIndexDigest","platformLeafDigest","productionProbePath","productionProbeSha256","restrictedReviewPath","restrictedReviewSha256","requestPath","requestSha256","decisionPath","decisionSha256","authorityBasis","acceptedUtc","decisionRecordedUtc","coordinatorDecisionTimeUtc"}
    expected={"schema":"scholarchain.coordinator-private-operator-qualification.v2","status":"COORDINATOR_ACCEPTED_QUALIFIED_UNDER_HUMAN_STANDING_AUTHORIZATION","profile":"private-phase15-operator","imageKind":"operator","sourceManifestSha256":OPERATOR_RUNTIME_V3_MANIFEST_SHA256,"sourceContentSha256":OPERATOR_RUNTIME_V3_CONTENT_SHA256,"sourceCommit":release["sourceCommit"],"sourceTree":release["sourceTree"],"phase15RuntimeSourceRevision":release["phase15RuntimeSourceRevision"],"candidateContentSha256":OPERATOR_RUNTIME_V3_CONTENT_SHA256,"applicationBase":OPERATOR_RUNTIME_V3_APP_BASE,"awsCliSha256":release["awsCliSha256"],"gitSha256":release["gitSha256"],"baseAppImage":release["baseAppImage"],"imageIndexDigest":release["imageId"],"platformLeafDigest":release["platformDigest"],"authorityBasis":"HUMAN_STANDING_AUTHORIZATION_2026-11-25T17:50:54Z"}
    if not isinstance(qualification,dict) or set(qualification)!=qfields or any(qualification.get(k)!=v for k,v in expected.items()): raise Refuse("operator_v3_qualification_binding")
    if inventory.get("canonicalSha256")!=OPERATOR_RUNTIME_V3_CONTENT_SHA256 or inventory.get("applicationBase")!=OPERATOR_RUNTIME_V3_APP_BASE: raise Refuse("operator_v3_qualification_inventory_binding")
    _verify_coordinator_evidence(qualification,evidence_root,"operator")
    request=load(Path(qualification["requestPath"]))
    if not isinstance(request,dict) or request.get("privateOperatorSourceCommit")!=release["sourceCommit"] or not isinstance(request.get("source"),dict) or request["source"].get("commit")!=release["phase15RuntimeSourceRevision"]: raise Refuse("operator_v3_request_source_binding")
    decision=load(Path(qualification["decisionPath"]))
    decision_extras={"sourceContentSha256":OPERATOR_RUNTIME_V3_CONTENT_SHA256,"sourceTree":release["sourceTree"],"phase15RuntimeSourceRevision":release["phase15RuntimeSourceRevision"],"applicationBase":OPERATOR_RUNTIME_V3_APP_BASE,"awsCliSha256":release["awsCliSha256"],"gitSha256":release["gitSha256"],"baseAppImage":release["baseAppImage"]}
    if any(decision.get(k)!=v for k,v in decision_extras.items()): raise Refuse("operator_v3_decision_source_binding")
    return _operator_v3_external_bindings(release)


def _operator_v3_external_bindings(release):
    external={"phase14OperatorSourceRevision":release["sourceCommit"],"phase15RuntimeSourceRevision":release["phase15RuntimeSourceRevision"],"operatorImageIndexDigest":release["imageId"].removeprefix("sha256:"),"operatorImagePlatformDigest":release["platformDigest"].removeprefix("sha256:"),"operatorImageQualificationStatus":"QUALIFIED","operatorImageQualificationReceiptSha256":release["qualificationSha256"]}
    required={"phase14OperatorSourceRevision","phase15RuntimeSourceRevision","operatorImageIndexDigest","operatorImagePlatformDigest","operatorImageQualificationStatus","operatorImageQualificationReceiptSha256"}
    if set(external)!=required or external["operatorImageQualificationStatus"]!="QUALIFIED" or not HEX.fullmatch(external["operatorImageQualificationReceiptSha256"]): raise Refuse("operator_v3_external_qualification_bindings")
    return external


def expected_operator_labels_for_release(release):
    if "phase15RuntimeSourceRevision" in release:
        return {"io.scholarchain.runtime-kind":"private-phase15-operator", "io.scholarchain.operator.source-commit":release["sourceCommit"], "io.scholarchain.operator.source-tree":release["sourceTree"], "io.scholarchain.operator.phase15-source-commit":release["phase15RuntimeSourceRevision"], "io.scholarchain.operator.source-manifest-sha256":OPERATOR_RUNTIME_V3_MANIFEST_SHA256, "io.scholarchain.operator.source-content-sha256":OPERATOR_RUNTIME_V3_CONTENT_SHA256, "io.scholarchain.operator.aws-cli-sha256":release["awsCliSha256"], "io.scholarchain.operator.git-sha256":release["gitSha256"], "io.scholarchain.operator.base-app-image":release["baseAppImage"]}
    return {"io.scholarchain.runtime-kind":"private-phase15-operator", "io.scholarchain.operator.source-commit":release["sourceCommit"], "io.scholarchain.operator.source-tree":release["sourceTree"], "io.scholarchain.operator.source-content-sha256":OPERATOR_RUNTIME_CONTENT_SHA256, "io.scholarchain.operator.aws-cli-sha256":release["awsCliSha256"], "io.scholarchain.operator.git-sha256":release["gitSha256"], "io.scholarchain.operator.base-app-image":release["baseAppImage"]}


def _validate_operator_release(release, evidence_root, app_release):
    legacy_keys = {"imageId", "platformDigest", "immutableTag", "sourceCommit", "sourceTree", "runtimeSourceRoot", "runtimeSourceManifestPath", "runtimeSourceManifestSha256", "runtimeSourceContentSha256", "awsCliSha256", "gitSha256", "baseAppImage", "imageManifestPath", "imageManifestSha256", "qualificationPath", "qualificationSha256"}
    v3_keys = legacy_keys | {"phase15RuntimeSourceRevision"}
    if not isinstance(release, dict) or set(release) not in (legacy_keys, v3_keys): raise Refuse("operator_release_fields")
    is_v3 = set(release)==v3_keys
    for field in ("imageId", "platformDigest"):
        if not isinstance(release[field], str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", release[field]): raise Refuse("operator_release_digest")
    for field in ("sourceCommit", "sourceTree"):
        if not isinstance(release[field], str) or not re.fullmatch(r"[0-9a-f]{40}", release[field]): raise Refuse("operator_release_source_identity")
    if is_v3 and (not isinstance(release["phase15RuntimeSourceRevision"],str) or not re.fullmatch(r"[0-9a-f]{40}",release["phase15RuntimeSourceRevision"])): raise Refuse("operator_v3_runtime_source_revision")
    for field in ("awsCliSha256", "gitSha256", "imageManifestSha256", "qualificationSha256"):
        if not isinstance(release[field], str) or not HEX.fullmatch(release[field]): raise Refuse("operator_release_sha")
    expected_manifest=OPERATOR_RUNTIME_V3_MANIFEST_SHA256 if is_v3 else OPERATOR_RUNTIME_MANIFEST_SHA256
    expected_content=OPERATOR_RUNTIME_V3_CONTENT_SHA256 if is_v3 else OPERATOR_RUNTIME_CONTENT_SHA256
    if release["runtimeSourceManifestSha256"] != expected_manifest or release["runtimeSourceContentSha256"] != expected_content: raise Refuse("operator_runtime_manifest_binding")
    if not isinstance(release["baseAppImage"], str) or not re.fullmatch(r"[^\s@]+@sha256:[0-9a-f]{64}", release["baseAppImage"]) or not release["baseAppImage"].endswith("@" + app_release["imageId"]): raise Refuse("operator_base_app_image_binding")
    if not isinstance(release["immutableTag"], str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", release["immutableTag"]): raise Refuse("operator_immutable_tag")
    inventory=verify_operator_runtime_inventory_v3(release,app_release) if is_v3 else None
    if not is_v3: verify_operator_runtime_source(release)
    evidence_paths = [Path(release[name]).resolve() for name in ("imageManifestPath", "qualificationPath")]
    if any(not path.is_file() or not path.is_relative_to(evidence_root) for path in evidence_paths): raise Refuse("operator_release_evidence_path")
    if sha(evidence_paths[0]) != release["imageManifestSha256"] or sha(evidence_paths[1]) != release["qualificationSha256"]: raise Refuse("operator_release_evidence_hash")
    image_manifest = load(evidence_paths[0])
    if is_v3:
        image_fields={"schema","imageKind","sourceCommit","sourceTree","phase15RuntimeSourceRevision","runtimeSourceManifestSha256","runtimeSourceContentSha256","applicationBase","awsCliSha256","gitSha256","baseAppImage","imageIndexDigest","platformLeafDigest","labels"}
        labels=expected_operator_labels_for_release(release)
        expected_image={"schema":"scholarchain.private-phase15-operator-image-manifest.v2","imageKind":"operator","sourceCommit":release["sourceCommit"],"sourceTree":release["sourceTree"],"phase15RuntimeSourceRevision":release["phase15RuntimeSourceRevision"],"runtimeSourceManifestSha256":OPERATOR_RUNTIME_V3_MANIFEST_SHA256,"runtimeSourceContentSha256":OPERATOR_RUNTIME_V3_CONTENT_SHA256,"applicationBase":OPERATOR_RUNTIME_V3_APP_BASE,"awsCliSha256":release["awsCliSha256"],"gitSha256":release["gitSha256"],"baseAppImage":release["baseAppImage"],"imageIndexDigest":release["imageId"],"platformLeafDigest":release["platformDigest"],"labels":labels}
        if not isinstance(image_manifest,dict) or set(image_manifest)!=image_fields or image_manifest!=expected_image: raise Refuse("operator_v3_image_manifest_binding")
        qualification=load(evidence_paths[1]); _verify_operator_v3_qualification(qualification,release,inventory,evidence_root)
    else:
        fields = {"schema", "imageKind", "sourceCommit", "sourceTree", "runtimeSourceManifestSha256", "runtimeSourceContentSha256", "awsCliSha256", "gitSha256", "baseAppImage", "imageIndexDigest", "platformLeafDigest", "labels"}
        if not isinstance(image_manifest, dict) or set(image_manifest) != fields or image_manifest.get("schema") != "scholarchain.private-phase15-operator-image-manifest.v1" or image_manifest.get("imageKind") != "operator": raise Refuse("operator_image_manifest_shape")
        expected_labels = expected_operator_labels_for_release(release)
        for field, expected in (("sourceCommit",release["sourceCommit"]),("sourceTree",release["sourceTree"]),("runtimeSourceManifestSha256",OPERATOR_RUNTIME_MANIFEST_SHA256),("runtimeSourceContentSha256",OPERATOR_RUNTIME_CONTENT_SHA256),("awsCliSha256",release["awsCliSha256"]),("gitSha256",release["gitSha256"]),("baseAppImage",release["baseAppImage"]),("imageIndexDigest",release["imageId"]),("platformLeafDigest",release["platformDigest"])):
            if image_manifest.get(field) != expected: raise Refuse("operator_image_manifest_" + field)
        if image_manifest.get("labels") != expected_labels: raise Refuse("operator_image_manifest_labels")
        qualification = load(evidence_paths[1])
        if qualification.get("schema") == OPERATOR_QUALIFICATION_SCHEMA and qualification.get("status") == "HUMAN_ACCEPTED_QUALIFIED":
            qfields = {"schema", "status", "profile", "sourceManifestSha256", "sourceContentSha256", "sourceCommit", "sourceTree", "awsCliSha256", "gitSha256", "baseAppImage", "imageIndexDigest", "platformLeafDigest", "acceptedBy", "acceptedUtc"}
            expected_legacy = {"schema":OPERATOR_QUALIFICATION_SCHEMA,"status":"HUMAN_ACCEPTED_QUALIFIED","profile":"private-phase15-operator","sourceManifestSha256":OPERATOR_RUNTIME_MANIFEST_SHA256,"sourceContentSha256":OPERATOR_RUNTIME_CONTENT_SHA256,"sourceCommit":release["sourceCommit"],"sourceTree":release["sourceTree"],"awsCliSha256":release["awsCliSha256"],"gitSha256":release["gitSha256"],"baseAppImage":release["baseAppImage"],"imageIndexDigest":release["imageId"],"platformLeafDigest":release["platformDigest"]}
            if set(qualification) != qfields or any(qualification.get(k) != v for k,v in expected_legacy.items()) or not isinstance(qualification.get("acceptedBy"),str) or not qualification["acceptedBy"].strip(): raise Refuse("operator_qualification_binding")
            _utc(qualification.get("acceptedUtc"),"operator_qualification_accepted")
        else:
            cfields = {"schema", "status", "imageKind", "profile", "sourceManifestSha256", "sourceCommit", "candidateContentSha256", "imageIndexDigest", "platformLeafDigest", "productionProbePath", "productionProbeSha256", "restrictedReviewPath", "restrictedReviewSha256", "requestPath", "requestSha256", "decisionPath", "decisionSha256", "authorityBasis", "acceptedUtc"}
            expected_c = {"schema":"scholarchain.coordinator-image-qualification.v1", "status":"COORDINATOR_ACCEPTED_QUALIFIED_UNDER_HUMAN_STANDING_AUTHORIZATION", "imageKind":"operator", "profile":"private-phase15-operator", "sourceManifestSha256":OPERATOR_RUNTIME_MANIFEST_SHA256, "sourceCommit":release["sourceCommit"], "candidateContentSha256":OPERATOR_RUNTIME_CONTENT_SHA256, "imageIndexDigest":release["imageId"], "platformLeafDigest":release["platformDigest"], "authorityBasis":"HUMAN_STANDING_AUTHORIZATION_2026-11-25T17:50:54Z"}
            if set(qualification) != cfields or any(qualification.get(k) != v for k,v in expected_c.items()): raise Refuse("operator_qualification_authority_or_binding")
            _verify_coordinator_evidence(qualification, evidence_root, "operator")
            _utc(qualification.get("acceptedUtc"),"operator_qualification_accepted")
    result={k:release[k] for k in (legacy_keys if not is_v3 else v3_keys) if k not in {"runtimeSourceRoot","imageManifestPath","qualificationPath"}}
    return result


def _validate_loader_release(m, evidence_root):
    release=m.get("loaderRelease")
    keys={"imageId","platformDigest","immutableTag","sourceCommit","baseAppCommit","baseAppImageId","driverJarSha256","entrypointSha256","classpathSha256","freezeManifestPath","freezeManifestSha256","artifactReviewPath","artifactReviewSha256","sourceAssociationPath","sourceAssociationSha256","coordinatorAcceptancePath","coordinatorAcceptanceSha256"}
    if not isinstance(release,dict) or set(release)!=keys: raise Refuse("loader_release_fields")
    expected={"imageId":PRIVATE_LOADER_INDEX,"platformDigest":PRIVATE_LOADER_LEAF,"sourceCommit":PRIVATE_LOADER_SOURCE_COMMIT,"baseAppCommit":PRIVATE_LOADER_BASE_APP_COMMIT,"baseAppImageId":PRIVATE_LOADER_BASE_APP_INDEX,"driverJarSha256":PRIVATE_LOADER_JAR,"entrypointSha256":PRIVATE_LOADER_ENTRYPOINT,"classpathSha256":PRIVATE_LOADER_CLASSPATH,"freezeManifestSha256":PRIVATE_LOADER_FREEZE_SHA256,"artifactReviewSha256":PRIVATE_LOADER_REVIEW_SHA256,"sourceAssociationSha256":PRIVATE_LOADER_ASSOCIATION_SHA256}
    if any(release.get(k)!=v for k,v in expected.items()): raise Refuse("loader_artifact_identity_binding")
    if release.get("baseAppCommit")!=m["appRelease"].get("sourceCommit") or m["appRelease"].get("imageId")!="sha256:"+PRIVATE_LOADER_BASE_APP_INDEX.split(":",1)[1]: raise Refuse("loader_qualified_app_base_binding")
    if not isinstance(release.get("immutableTag"),str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}",release["immutableTag"]) or release["immutableTag"] in {m.get("appImmutableTag"),m.get("operatorImmutableTag")}: raise Refuse("loader_immutable_tag_binding")
    paths={}
    for field,sha_field in (("freezeManifestPath","freezeManifestSha256"),("artifactReviewPath","artifactReviewSha256"),("sourceAssociationPath","sourceAssociationSha256"),("coordinatorAcceptancePath","coordinatorAcceptanceSha256")):
        original=Path(release[field]); path=original.resolve()
        expected_path={"freezeManifestPath":PRIVATE_LOADER_FREEZE_PATH,"artifactReviewPath":PRIVATE_LOADER_REVIEW_PATH,"sourceAssociationPath":PRIVATE_LOADER_ASSOCIATION_PATH}.get(field)
        if original.is_symlink() or not path.is_file() or path.stat().st_size>65536 or sha(path)!=release[sha_field] or (expected_path is not None and path!=expected_path.resolve()) or (field=="coordinatorAcceptancePath" and not path.is_relative_to(evidence_root)): raise Refuse("loader_evidence_binding_"+field)
        parent=original.parent
        while parent!=parent.parent:
            if parent.is_symlink(): raise Refuse("loader_evidence_parent_symlink_"+field)
            parent=parent.parent
        paths[field]=path
    freeze=load(paths["freezeManifestPath"])
    if freeze.get("schema")!="scholarchain.private-loader-candidate-freeze.v1" or freeze.get("status")!="FROZEN_LOCAL_AUXILIARY_CANDIDATE_NOT_PUBLICATION_OR_LIVE_QUALIFIED" or freeze.get("sourceCommit")!=PRIVATE_LOADER_SOURCE_COMMIT or freeze.get("baseAppCommit")!=PRIVATE_LOADER_BASE_APP_COMMIT or freeze.get("baseAppImageId")!=PRIVATE_LOADER_BASE_APP_INDEX or freeze.get("auxiliaryImageId")!=PRIVATE_LOADER_INDEX or freeze.get("driverJarSha256")!=PRIVATE_LOADER_JAR: raise Refuse("loader_freeze_manifest_binding")
    review=load(paths["artifactReviewPath"])
    if review.get("status")!="PASS_WITH_LIMITATIONS_LOCAL_ARTIFACT_ONLY" or review.get("freeze",{}).get("sha256")!=PRIVATE_LOADER_FREEZE_SHA256: raise Refuse("loader_artifact_review_binding")
    association=load(paths["sourceAssociationPath"])
    if association.get("schema")!="scholarchain.private-loader-source-association.v1" or association.get("status")!="VERIFIED_SELECTED_SOURCE_BYTES_MATCH_COMMITTED_AUX_COHORT" or association.get("sourceCommit")!=PRIVATE_LOADER_SOURCE_COMMIT or association.get("baseApplicationCommit")!=PRIVATE_LOADER_BASE_APP_COMMIT or association.get("baseApplicationImageId")!=PRIVATE_LOADER_BASE_APP_INDEX: raise Refuse("loader_source_association_binding")
    rows=association.get("files")
    if not isinstance(rows,list) or {r.get("path"):r.get("sha") for r in rows if isinstance(r,dict)}!=PRIVATE_LOADER_FILES: raise Refuse("loader_source_file_closure")
    acceptance=load(paths["coordinatorAcceptancePath"])
    fields={"schema","status","artifactKind","sourceCommit","baseAppCommit","baseAppImageId","imageIndexDigest","platformLeafDigest","driverJarSha256","entrypointSha256","classpathSha256","freezeManifestSha256","artifactReviewSha256","sourceAssociationSha256"}
    accepted={"schema":"scholarchain.coordinator-private-loader-artifact-acceptance.v1","status":"COORDINATOR_ACCEPTED_LOCAL_AUXILIARY_ARTIFACT","artifactKind":"private-storage-loader","sourceCommit":PRIVATE_LOADER_SOURCE_COMMIT,"baseAppCommit":PRIVATE_LOADER_BASE_APP_COMMIT,"baseAppImageId":PRIVATE_LOADER_BASE_APP_INDEX,"imageIndexDigest":PRIVATE_LOADER_INDEX,"platformLeafDigest":PRIVATE_LOADER_LEAF,"driverJarSha256":PRIVATE_LOADER_JAR,"entrypointSha256":PRIVATE_LOADER_ENTRYPOINT,"classpathSha256":PRIVATE_LOADER_CLASSPATH,"freezeManifestSha256":PRIVATE_LOADER_FREEZE_SHA256,"artifactReviewSha256":PRIVATE_LOADER_REVIEW_SHA256,"sourceAssociationSha256":PRIVATE_LOADER_ASSOCIATION_SHA256}
    if not isinstance(acceptance,dict) or set(acceptance)!=fields or acceptance!=accepted: raise Refuse("loader_coordinator_artifact_acceptance_binding")
    return {"imageId":PRIVATE_LOADER_INDEX,"platformDigest":PRIVATE_LOADER_LEAF,"sourceCommit":PRIVATE_LOADER_SOURCE_COMMIT,"artifactAcceptanceSha256":release["coordinatorAcceptanceSha256"]}


def validate_manifest(m, git_path, git_runner=subprocess.run):
    if not isinstance(m, dict) or m.get("schema") not in {SCHEMA,LOADER_SCHEMA,APP_ONLY_SCHEMA}: raise Refuse("manifest_schema")
    app_only=m.get("schema")==APP_ONLY_SCHEMA
    validate_mode_contract(m)
    has_loader=m.get("schema")==LOADER_SCHEMA
    required = {"schema", "releaseMode", "operatorSource", "taskEvidenceRoot", "account", "region", "appRelease", "repositories", "docker", "aws", "git", "requestSha256", "maximumRunCents", "maximumImageBytes", "maximumDurationSeconds", "expectedCalls", "networkExposure", "cost", "receiptPath", "journalPath", "notBeforeUtc", "expiresAtUtc", "appImmutableTag"}
    if not app_only: required |= {"operatorRelease", "operatorImmutableTag"}
    if has_loader: required |= {"loaderRelease","loaderImmutableTag"}
    if set(m) != required: raise Refuse("manifest_fields")
    if app_only:
        if m["releaseMode"] != APP_ONLY_MODE: raise Refuse("app_only_release_mode")
    elif m["releaseMode"] not in {"NATIVE_BEDROCK_TITAN_V2_512", "LEGACY_HISTORICAL_LOCAL_ONLY"}: raise Refuse("release_mode")
    if not isinstance(m["operatorSource"], dict) or set(m["operatorSource"]) != {"baseCommit", "root", "commit", "tree", "clean", "logicalPath", "publisherSha256"} or m["operatorSource"]["baseCommit"] != HISTORICAL_BASE_COMMIT or not HEX.fullmatch(m["operatorSource"]["publisherSha256"]): raise Refuse("operator_source_binding")
    expected_evidence_root = (Path(m["operatorSource"]["root"]).resolve() / TASK_EVIDENCE_REL).resolve()
    if str(Path(m["taskEvidenceRoot"]).resolve()) != str(expected_evidence_root) or not expected_evidence_root.is_dir(): raise Refuse("task_evidence_root_binding")
    verify_operator_source(m["operatorSource"], git_path, git_runner)
    if m["releaseMode"] == "LEGACY_HISTORICAL_LOCAL_ONLY":
        if m["appRelease"].get("imageId") != LEGACY_IMAGE_ID or m["appRelease"].get("sourceCommit") != LEGACY_COMMIT: raise Refuse("legacy_profile_binding")
        raise Refuse("legacy_profile_is_local_validate_only")
    app = _validate_qualified_release(m["appRelease"], "app", expected_evidence_root)
    if app_only:
        if m["appRelease"]["immutableTag"] != m["appImmutableTag"]: raise Refuse("app_only_immutable_tag_binding")
    else:
        operator = _validate_operator_release(m["operatorRelease"], expected_evidence_root, m["appRelease"])
        if m["appRelease"]["immutableTag"] != m["appImmutableTag"] or m["operatorRelease"]["immutableTag"] != m["operatorImmutableTag"] or m["appImmutableTag"] == m["operatorImmutableTag"]: raise Refuse("separate_immutable_release_tags_required")
    if not re.fullmatch(r"[0-9]{12}", m["account"]) or m["region"] != "us-east-2": raise Refuse("account_region")
    if not HEX.fullmatch(m["requestSha256"]) or type(m["maximumRunCents"]) is not int or not 1 <= m["maximumRunCents"] <= 2500 or type(m["maximumImageBytes"]) is not int or m["maximumImageBytes"] <= 0 or type(m["maximumDurationSeconds"]) is not int or not 1 <= m["maximumDurationSeconds"] <= 1800: raise Refuse("request_cost_size_or_duration_bound")
    expected = ({"dockerIndexInspect":1,"dockerPlatformInspect":1,"dockerTag":7,"dockerPush":7,"ecrRepositoryRead":7,"ecrManifestRead":7,"stsIdentityRead":1} if app_only else {"dockerIndexInspect":2+int(has_loader),"dockerPlatformInspect":2+int(has_loader),"dockerTag":8+int(has_loader),"dockerPush":8+int(has_loader),"ecrRepositoryRead":7,"ecrManifestRead":8+int(has_loader),"stsIdentityRead":1})
    if m["expectedCalls"] != expected or m["networkExposure"] != "DOCKER_AND_AWS_INTERNAL_HTTP_CALLS_AND_TRANSFER_BYTES_NOT_EXACTLY_BOUNDED; GROSS_COST_CEILING_AND_WALLTIME_REQUIRED": raise Refuse("expected_call_or_network_exposure_bounds")
    validate_cost(m)
    if not isinstance(m["receiptPath"], str) or not isinstance(m["journalPath"], str) or Path(m["receiptPath"]).exists() or Path(m["journalPath"]).exists() or Path(m["receiptPath"]).resolve() == Path(m["journalPath"]).resolve(): raise Refuse("receipt_paths_must_be_new_and_distinct")
    for output_path in (Path(m["receiptPath"]).resolve(), Path(m["journalPath"]).resolve()):
        if not output_path.is_relative_to(expected_evidence_root) or not output_path.parent.is_dir(): raise Refuse("receipt_path_outside_task_evidence_root")
    tags = (m["appImmutableTag"],) if app_only else (m["appImmutableTag"],m["operatorImmutableTag"])
    for tag in tags:
        if not isinstance(tag,str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}",tag): raise Refuse("immutable_tag")
    if set(m["repositories"]) != set(ROLES): raise Refuse("repository_role_closure")
    prefix = f"{m['account']}.dkr.ecr.{m['region']}.amazonaws.com/"
    paths=[]; common_prefixes=set()
    for role,uri in m["repositories"].items():
        if not isinstance(uri,str) or not uri.startswith(prefix) or ":" in uri or "@" in uri: raise Refuse("repository_account_region_or_url_"+role)
        path=uri[len(prefix):]
        if not re.fullmatch(r"[a-z0-9][a-z0-9._/-]*",path) or path.endswith("/") or path.split("/")[-1]!=role: raise Refuse("repository_path_role_"+role)
        paths.append(path); common_prefixes.add(path.rsplit("/",1)[0] if "/" in path else "")
    if len(set(paths)) != 7 or len(common_prefixes) != 1: raise Refuse("repository_prefix_or_uniqueness")
    if has_loader:
        if m.get("loaderImmutableTag")!=m["loaderRelease"].get("immutableTag") or m["loaderImmutableTag"] in {m["appImmutableTag"],m["operatorImmutableTag"]}: raise Refuse("loader_separate_immutable_tag_required")
        _validate_loader_release(m,expected_evidence_root)
    return True


def _utc(value, field):
    try: parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, TypeError, ValueError): raise Refuse(field + "_time_format")
    if parsed.tzinfo is None: raise Refuse(field + "_timezone_required")
    return parsed.astimezone(timezone.utc)


def validate_cost(m):
    c = m["cost"]
    common = {"ledgerPath", "ledgerSha256", "contextPath", "contextSha256", "cumulativeCeilingCents", "residualCarryCents", "runKnownCents", "runResidualCents"}
    legacy_keys = common | {"reconciledGrossCents"}
    estimated_keys = common | {"estimatedGrossCents"}
    if not isinstance(c, dict) or set(c) not in (legacy_keys, estimated_keys) or not HEX.fullmatch(c.get("ledgerSha256", "")) or not HEX.fullmatch(c.get("contextSha256", "")): raise Refuse("ledger_cost_manifest")
    evidence_root = Path(m["taskEvidenceRoot"]).resolve()
    paths = [Path(c["ledgerPath"]).resolve(), Path(c["contextPath"]).resolve()]
    if any(not p.is_relative_to(evidence_root) for p in paths): raise Refuse("ledger_evidence_outside_task_root")
    if sha(paths[0]) != c["ledgerSha256"] or sha(paths[1]) != c["contextSha256"]: raise Refuse("ledger_evidence_hash_mismatch")
    ledger, context = load(paths[0]), load(paths[1])
    if not isinstance(ledger, dict) or not isinstance(context, dict): raise Refuse("ledger_receipt_or_context_object")
    if ledger.get("schema") == "scholarchain.ecr-cost-ledger.v1":
        lkeys = {"schema", "status", "account", "currency", "cumulativeCeilingCents", "reconciledGrossCents", "residualCarryCents", "observedUtc", "cutoffUtc"}
        ckeys = {"schema", "status", "account", "currency", "ledgerSha256", "cumulativeCeilingCents", "reconciledGrossCents", "residualCarryCents", "observedUtc", "cutoffUtc", "sourceEvidenceSha256", "approvalId"}
        if set(c) != legacy_keys or set(ledger) != lkeys or ledger["status"] != "RECONCILED_READONLY": raise Refuse("ledger_receipt_schema_or_status")
        if set(context) != ckeys or context.get("schema") != "scholarchain.ecr-cost-context.v1" or context.get("status") != "HUMAN_ACCEPTED_LEDGER_CONTEXT": raise Refuse("ledger_context_schema_or_status")
        if ledger["account"] != m["account"] or context["account"] != m["account"] or ledger["currency"] != "USD" or context["currency"] != "USD": raise Refuse("ledger_account_or_currency")
        for field in ("cumulativeCeilingCents", "reconciledGrossCents", "residualCarryCents", "observedUtc", "cutoffUtc"):
            if ledger[field] != context[field] or c.get(field) is not None and c.get(field) != ledger[field]: raise Refuse("ledger_context_mismatch_" + field)
        if context["ledgerSha256"] != c["ledgerSha256"] or not HEX.fullmatch(context["sourceEvidenceSha256"]) or not isinstance(context["approvalId"], str) or not context["approvalId"]: raise Refuse("ledger_context_binding")
        numeric = (ledger["cumulativeCeilingCents"], ledger["reconciledGrossCents"], ledger["residualCarryCents"], c["runKnownCents"], c["runResidualCents"])
        if any(type(v) is not int or v < 0 for v in numeric) or ledger["cumulativeCeilingCents"] != 2500 or ledger["reconciledGrossCents"] + ledger["residualCarryCents"] + m["maximumRunCents"] > ledger["cumulativeCeilingCents"] or c["runKnownCents"] + c["runResidualCents"] > m["maximumRunCents"]: raise Refuse("cumulative_gross_cost_ceiling")
        now = datetime.now(timezone.utc); observed = _utc(ledger["observedUtc"], "ledger_observed"); cutoff = _utc(ledger["cutoffUtc"], "ledger_cutoff"); expiry = _utc(m["expiresAtUtc"], "approval_expiry")
        if observed > now or (now - observed).total_seconds() > 300 or cutoff <= expiry: raise Refuse("ledger_freshness_or_cutoff")
        return

    if ledger.get("schema") != "scholarchain.ecr-cost-ledger.v2-coordinator-estimated" or set(c) != estimated_keys:
        raise Refuse("ledger_receipt_schema_or_status")
    ledger_keys = {"schema", "status", "account", "currency", "cumulativeCeilingCents", "estimatedGrossCents", "residualCarryCents", "billingObservedUtc", "billingDataCutoffUtc", "sourceEvidencePath", "sourceEvidenceSha256", "accountingPreparedUtc", "costScopeExpiresUtc"}
    context_keys = {"schema", "status", "account", "currency", "ledgerSha256", "cumulativeCeilingCents", "estimatedGrossCents", "residualCarryCents", "billingObservedUtc", "billingDataCutoffUtc", "sourceEvidencePath", "sourceEvidenceSha256", "authorityRecordPath", "authorityRecordSha256", "accountingPreparedUtc", "costScopeExpiresUtc"}
    if set(ledger) != ledger_keys or ledger.get("status") != "COORDINATOR_ESTIMATED_READONLY": raise Refuse("estimated_ledger_schema_or_status")
    if set(context) != context_keys or context.get("schema") != "scholarchain.ecr-cost-context.v2-coordinator-estimated" or context.get("status") != "COORDINATOR_ESTIMATED_LEDGER_CONTEXT": raise Refuse("estimated_context_schema_or_status")
    if ledger.get("account") != m["account"] or context.get("account") != m["account"] or ledger.get("currency") != "USD" or context.get("currency") != "USD": raise Refuse("ledger_account_or_currency")
    if context.get("ledgerSha256") != c["ledgerSha256"]: raise Refuse("estimated_ledger_context_binding")
    compare_fields = ("cumulativeCeilingCents", "estimatedGrossCents", "residualCarryCents", "billingObservedUtc", "billingDataCutoffUtc", "sourceEvidencePath", "sourceEvidenceSha256", "accountingPreparedUtc", "costScopeExpiresUtc")
    for field in compare_fields:
        if ledger.get(field) != context.get(field) or field in c and c.get(field) != ledger.get(field): raise Refuse("estimated_ledger_context_mismatch_" + field)
    if ledger.get("billingDataCutoffUtc") is not None or type(ledger.get("sourceEvidenceSha256")) is not str or not HEX.fullmatch(ledger["sourceEvidenceSha256"]):
        raise Refuse("estimated_billing_cutoff_or_source_binding")
    source_evidence = Path(ledger["sourceEvidencePath"])
    if source_evidence.is_symlink(): raise Refuse("estimated_source_evidence_symlink")
    source_evidence = source_evidence.resolve()
    if not source_evidence.is_relative_to(evidence_root) or not source_evidence.is_file() or source_evidence.stat().st_size > 1_048_576 or sha(source_evidence) != ledger["sourceEvidenceSha256"]:
        raise Refuse("estimated_source_evidence_hash")
    authority_path = Path(context["authorityRecordPath"])
    if authority_path.is_symlink(): raise Refuse("estimated_authority_record_symlink")
    authority_path = authority_path.resolve()
    if not authority_path.is_relative_to(evidence_root) or not authority_path.is_file() or not HEX.fullmatch(context["authorityRecordSha256"]) or sha(authority_path) != context["authorityRecordSha256"]:
        raise Refuse("estimated_authority_record_hash")
    authority = load(authority_path)
    authority_keys = {"schema", "status", "account", "currency", "cumulativeCeilingCents", "estimatedGrossCents", "residualCarryCents", "billingObservedUtc", "billingDataCutoffUtc", "sourceEvidenceSha256", "authorityBasis", "personalHumanExactCostApproval", "recordedUtc"}
    if (not isinstance(authority, dict) or set(authority) != authority_keys or
            authority.get("schema") != "scholarchain.coordinator-cost-basis.v1" or
            authority.get("status") != "COORDINATOR_ESTIMATED_COST_BASIS" or
            authority.get("authorityBasis") != "HUMAN_STANDING_AUTHORIZATION_2026-11-25T17:50:54Z" or
            authority.get("personalHumanExactCostApproval") is not False):
        raise Refuse("estimated_authority_record_schema_or_status")
    for field in ("account", "currency", "cumulativeCeilingCents", "estimatedGrossCents", "residualCarryCents", "billingObservedUtc", "billingDataCutoffUtc", "sourceEvidenceSha256"):
        if authority.get(field) != ledger.get(field): raise Refuse("estimated_authority_binding_" + field)
    if type(authority.get("recordedUtc")) is not str: raise Refuse("estimated_authority_record_time")

    numeric = (ledger.get("cumulativeCeilingCents"), ledger.get("estimatedGrossCents"), ledger.get("residualCarryCents"), c.get("runKnownCents"), c.get("runResidualCents"))
    if any(type(value) is not int or value < 0 for value in numeric) or ledger["cumulativeCeilingCents"] != 2500 or ledger["estimatedGrossCents"] + ledger["residualCarryCents"] + m["maximumRunCents"] > 2500 or c["runKnownCents"] + c["runResidualCents"] > m["maximumRunCents"]:
        raise Refuse("cumulative_gross_cost_ceiling")
    try:
        now = datetime.now(timezone.utc)
        observed = _utc(ledger["billingObservedUtc"], "billing_observed") if ledger["billingObservedUtc"] is not None else None
        prepared = _utc(ledger["accountingPreparedUtc"], "accounting_prepared")
        scope_expiry = _utc(ledger["costScopeExpiresUtc"], "cost_scope_expiry")
        approval_expiry = _utc(m["expiresAtUtc"], "approval_expiry")
        recorded = _utc(authority["recordedUtc"], "authority_recorded")
    except Refuse:
        raise
    if ((observed is not None and observed > recorded) or recorded > prepared or prepared > now or
            (now - prepared).total_seconds() > 300 or scope_expiry < approval_expiry or
            scope_expiry <= now or (scope_expiry - prepared).total_seconds() > 900):
        raise Refuse("estimated_cost_freshness_or_expiry")


def validate_tools(m, docker_path, aws_path, git_path):
    if not isinstance(m.get("docker"), dict) or set(m["docker"]) != {"path", "sha256", "endpoint", "credentialHelperContextReceiptPath", "credentialHelperContextReceiptSha256", "credentialHelperName", "credentialHelperPath", "credentialHelperSha256"}: raise Refuse("docker_binding")
    if not isinstance(m.get("aws"), dict) or set(m["aws"]) != {"path", "sha256", "profile", "expectedRoleArn", "expectedPrincipalArn", "contextHelperPath", "contextHelperSha256", "resolverPointerPath", "resolverPointerSha256"}: raise Refuse("aws_binding")
    for key, path in (("docker", docker_path), ("aws", aws_path)):
        spec = m[key]
        if str(path.resolve()) != str(Path(spec["path"]).resolve()) or not HEX.fullmatch(spec["sha256"]) or sha(path) != spec["sha256"]: raise Refuse(key + "_tool_binding")
    if not isinstance(m.get("git"), dict) or set(m["git"]) != {"path", "sha256"} or str(git_path.resolve()) != str(Path(m["git"]["path"]).resolve()) or not HEX.fullmatch(m["git"]["sha256"]) or sha(git_path) != m["git"]["sha256"]: raise Refuse("git_tool_binding")
    if m["docker"]["endpoint"] != "npipe:////./pipe/dockerDesktopLinuxEngine": raise Refuse("docker_endpoint_binding")
    helper = Path(m["docker"]["credentialHelperPath"])
    helper_name = m["docker"]["credentialHelperName"]
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", helper_name) or not HEX.fullmatch(m["docker"]["credentialHelperSha256"]) or sha(helper) != m["docker"]["credentialHelperSha256"] or helper.name != "docker-credential-" + helper_name + (".exe" if sys.platform == "win32" else ""): raise Refuse("credential_helper_binary_binding")
    context_original = Path(m["docker"]["credentialHelperContextReceiptPath"])
    if context_original.is_symlink(): raise Refuse("credential_helper_receipt_symlink")
    context_path = context_original.resolve()
    if not context_path.is_relative_to(Path(m["taskEvidenceRoot"]).resolve()): raise Refuse("credential_helper_receipt_outside_task_evidence_root")
    if not HEX.fullmatch(m["docker"]["credentialHelperContextReceiptSha256"]) or sha(context_path) != m["docker"]["credentialHelperContextReceiptSha256"]: raise Refuse("credential_helper_context_receipt_hash")
    context = load(context_path)
    context_keys = {"schema", "status", "account", "region", "registry", "helperName", "helperSha256", "endpoint", "principalArn", "observedUtc", "approvalId", "cacheDisableProofPath", "cacheDisableProofSha256", "helperVersion"}
    if not isinstance(context, dict) or set(context) != context_keys or context.get("schema") != "scholarchain.approved-ecr-helper-context.v1" or context.get("status") != "APPROVED_CONTEXT_READY" or context.get("account") != m["account"] or context.get("region") != m["region"] or context.get("registry") != f"{m['account']}.dkr.ecr.{m['region']}.amazonaws.com" or context.get("helperName") != helper_name or context.get("helperSha256") != m["docker"]["credentialHelperSha256"] or context.get("endpoint") != m["docker"]["endpoint"] or context.get("principalArn") != m["aws"]["expectedPrincipalArn"] or not isinstance(context.get("helperVersion"),str) or not re.fullmatch(r"v?[0-9]+\.[0-9]+\.[0-9]+(?:[-+][A-Za-z0-9.-]+)?",context["helperVersion"]) or not context.get("approvalId"): raise Refuse("credential_helper_context_receipt_binding")
    if not isinstance(context["cacheDisableProofPath"],str) or not isinstance(context["cacheDisableProofSha256"],str): raise Refuse("credential_helper_cache_disable_proof_fields")
    cache_proof_original=Path(context["cacheDisableProofPath"])
    if cache_proof_original.is_symlink(): raise Refuse("credential_helper_cache_disable_proof_symlink")
    cache_proof=cache_proof_original.resolve()
    if not cache_proof.is_relative_to(Path(m["taskEvidenceRoot"]).resolve()) or not cache_proof.is_file() or not HEX.fullmatch(context["cacheDisableProofSha256"]) or sha(cache_proof) != context["cacheDisableProofSha256"]: raise Refuse("credential_helper_cache_disable_proof_hash")
    proof=load(cache_proof)
    proof_keys={"schema","implementation","helperName","helperVersion","helperSha256","disableEnvironment","disableValue","cacheReadDisabled","cacheWriteDisabled","sourceRepository","sourceRevision","sourceBuildFilePath","sourceBuildFileSha256","sourceFileCachePath","sourceFileCacheSha256","versionEvidencePath","versionEvidenceSha256","primaryFactsPath","primaryFactsSha256","independentReviewPath","independentReviewSha256"}
    if not isinstance(proof,dict) or set(proof)!=proof_keys or proof.get("schema")!="scholarchain.ecr-helper-cache-disable-support-proof.v1" or proof.get("implementation")!="amazon-ecr-credential-helper" or proof.get("sourceRepository")!="https://github.com/awslabs/amazon-ecr-credential-helper" or proof.get("helperName")!=helper_name or proof.get("helperVersion")!=context["helperVersion"] or proof.get("helperSha256")!=m["docker"]["credentialHelperSha256"] or proof.get("disableEnvironment")!="AWS_ECR_DISABLE_CACHE" or proof.get("disableValue")!="1" or proof.get("cacheReadDisabled") is not True or proof.get("cacheWriteDisabled") is not True or not isinstance(proof.get("sourceRevision"),str) or not re.fullmatch(r"[0-9a-f]{40}",proof["sourceRevision"]): raise Refuse("credential_helper_cache_disable_proof_schema_or_binding")
    # The proof is a typed evidence bundle, not a status string: all referenced
    # artifacts are content-bound under the task root and the exact facts/review
    # files are checked below. Review still has to inspect the pinned source.
    evidence_root=Path(m["taskEvidenceRoot"]).resolve()
    bound_files=(
        ("sourceBuildFilePath","sourceBuildFileSha256"),
        ("sourceFileCachePath","sourceFileCacheSha256"),
        ("versionEvidencePath","versionEvidenceSha256"),
        ("primaryFactsPath","primaryFactsSha256"),
        ("independentReviewPath","independentReviewSha256"),
    )
    for path_key,hash_key in bound_files:
        if not isinstance(proof[path_key],str) or not isinstance(proof[hash_key],str): raise Refuse("credential_helper_cache_proof_artifact_binding_"+path_key)
        original=Path(proof[path_key])
        if original.is_symlink(): raise Refuse("credential_helper_cache_proof_symlink_"+path_key)
        resolved=original.resolve()
        if not resolved.is_relative_to(evidence_root) or not resolved.is_file() or not HEX.fullmatch(proof[hash_key]) or sha(resolved)!=proof[hash_key]: raise Refuse("credential_helper_cache_proof_artifact_binding_"+path_key)
    version_evidence=load(Path(proof["versionEvidencePath"]))
    version_keys={"schema","helperName","helperVersion","helperSha256","argv","exitCode","stdoutPath","stdoutSha256","stdoutBytes"}
    if not isinstance(version_evidence,dict) or set(version_evidence)!=version_keys or version_evidence.get("schema")!="scholarchain.ecr-helper-version-evidence.v2" or version_evidence.get("helperName")!=helper_name or version_evidence.get("helperVersion")!=context["helperVersion"] or version_evidence.get("helperSha256")!=m["docker"]["credentialHelperSha256"] or type(version_evidence.get("exitCode")) is not int or version_evidence["exitCode"]!=0: raise Refuse("credential_helper_version_evidence_binding")
    if not isinstance(version_evidence["argv"],list) or version_evidence["argv"]!=[str(helper.resolve()),"-v"]: raise Refuse("credential_helper_version_command_binding")
    if not isinstance(version_evidence["stdoutPath"],str) or not isinstance(version_evidence["stdoutSha256"],str): raise Refuse("credential_helper_version_stdout_fields")
    stdout_original=Path(version_evidence["stdoutPath"])
    if stdout_original.is_symlink(): raise Refuse("credential_helper_version_stdout_symlink")
    stdout_path=stdout_original.resolve()
    if not stdout_path.is_relative_to(evidence_root) or not stdout_path.is_file() or not isinstance(version_evidence["stdoutSha256"],str) or not HEX.fullmatch(version_evidence["stdoutSha256"]) or sha(stdout_path)!=version_evidence["stdoutSha256"]: raise Refuse("credential_helper_version_stdout_hash")
    stdout_bytes=stdout_path.read_bytes()
    if type(version_evidence["stdoutBytes"]) is not int or version_evidence["stdoutBytes"]!=len(stdout_bytes) or len(stdout_bytes)==0 or len(stdout_bytes)>4096: raise Refuse("credential_helper_version_stdout_size")
    parse_ecr_helper_version_banner(stdout_bytes, expected_version=context["helperVersion"],
                                    expected_commit=proof["sourceRevision"])
    facts_path=Path(proof["primaryFactsPath"])
    if proof["primaryFactsSha256"]!=OFFICIAL_ECR_CACHE_FACTS_SHA256: raise Refuse("credential_helper_primary_facts_binding")
    review=load(Path(proof["independentReviewPath"]))
    review_keys={"schema","verdict","helperSha256","helperVersion","sourceRevision","sourceBuildFileSha256","sourceFileCacheSha256","primaryFactsSha256","proofSha256"}
    if not isinstance(review,dict) or set(review)!=review_keys or review.get("schema")!="scholarchain.ecr-helper-cache-disable-independent-review.v1" or review.get("verdict")!="PASS" or review.get("helperSha256")!=m["docker"]["credentialHelperSha256"] or review.get("helperVersion")!=context["helperVersion"] or review.get("sourceRevision")!=proof["sourceRevision"] or review.get("sourceBuildFileSha256")!=proof["sourceBuildFileSha256"] or review.get("sourceFileCacheSha256")!=proof["sourceFileCacheSha256"] or review.get("primaryFactsSha256")!=proof["primaryFactsSha256"] or review.get("proofSha256")!=hashlib.sha256(json.dumps({k:v for k,v in proof.items() if k!="independentReviewPath" and k!="independentReviewSha256"},sort_keys=True,separators=(",",":")).encode()).hexdigest(): raise Refuse("credential_helper_cache_disable_independent_review_binding")
    try: context_observed = datetime.fromisoformat(context["observedUtc"].replace("Z", "+00:00"))
    except (TypeError, ValueError): raise Refuse("credential_helper_context_receipt_time")
    if context_observed.tzinfo is None or context_observed > datetime.now(timezone.utc) or (datetime.now(timezone.utc) - context_observed).total_seconds() > 300: raise Refuse("credential_helper_context_receipt_stale")
    if m["aws"]["profile"] != PUBLISHER_PROFILE: raise Refuse("aws_profile_binding")
    context_helper=Path(m["aws"]["contextHelperPath"])
    expected_context=(Path(m["operatorSource"]["root"]).resolve() / WINDOWS_CONTEXT_RELATIVE).resolve()
    if context_helper.resolve() != expected_context or m["aws"]["contextHelperSha256"] != WINDOWS_CONTEXT_SHA256 or context_helper.is_symlink() or not context_helper.is_file() or sha(context_helper) != WINDOWS_CONTEXT_SHA256: raise Refuse("windows_context_helper_binding")
    pointer_path=Path(m["aws"]["resolverPointerPath"]).resolve()
    if pointer_path != SDK_RESOLVER_POINTER.resolve() or m["aws"]["resolverPointerSha256"] != SDK_RESOLVER_POINTER_SHA256 or not pointer_path.is_file() or sha(pointer_path) != SDK_RESOLVER_POINTER_SHA256: raise Refuse("aws_profile_resolver_pointer_binding")
    validate_role_principal_binding(m["account"],m["aws"]["expectedRoleArn"],m["aws"]["expectedPrincipalArn"])


def validate_role_principal_binding(account, role_arn, principal):
    """Bind IAM role paths to STS role names without dropping account/principal checks."""
    role_match=re.fullmatch(r"arn:aws:iam::([0-9]{12}):role/([A-Za-z0-9+=,.@_/-]+)",role_arn) if isinstance(role_arn,str) else None
    principal_match=re.fullmatch(r"arn:aws:sts::([0-9]{12}):assumed-role/([A-Za-z0-9+=,.@_/-]+)/([A-Za-z0-9+=,.@_-]{2,64})",principal) if isinstance(principal,str) else None
    if (not isinstance(account,str) or not re.fullmatch(r"[0-9]{12}",account) or not role_match or not principal_match
            or role_match.group(1)!=account or principal_match.group(1)!=account
            or principal_match.group(2)!=role_match.group(2).rsplit("/",1)[-1]):
        raise Refuse("aws_role_or_session_principal_binding")
    return True


def validate(m, approval, approval_sha, expected_approval_sha, docker_path, aws_path, git_path, git_runner=subprocess.run):
    validate_tools(m, docker_path, aws_path, git_path)
    validate_manifest(m, git_path, git_runner)
    expected_fields = {"schema", "manifestSha256", "manifest", "requestSha256", "approver", "approvalId", "decision"}
    if not isinstance(approval, dict) or set(approval) != expected_fields: raise Refuse("approval_fields")
    if not HEX.fullmatch(approval_sha) or approval_sha != expected_approval_sha: raise Refuse("approval_digest")
    if approval["schema"] != APPROVAL_SCHEMA or approval["decision"] != "APPROVE": raise Refuse("approval_decision")
    manifest_digest = hashlib.sha256(json.dumps(m, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    if approval["manifestSha256"] != manifest_digest or approval["manifest"] != m: raise Refuse("approval_manifest_binding")
    if not isinstance(approval["approver"], str) or not approval["approver"].strip() or not isinstance(approval["approvalId"], str) or not approval["approvalId"].strip(): raise Refuse("human_attribution")
    try:
        now = datetime.now(timezone.utc)
        start = datetime.fromisoformat(m["notBeforeUtc"].replace("Z", "+00:00"))
        end = datetime.fromisoformat(m["expiresAtUtc"].replace("Z", "+00:00"))
    except (TypeError, ValueError): raise Refuse("approval_time_format")
    if start.tzinfo is None or end.tzinfo is None or start > now or end <= now or end <= start: raise Refuse("approval_time_window")


def run(argv, runner=subprocess.run, env=None, timeout_seconds=120):
    """Run commands without shell or credential-valued argv; callers must gate first."""
    p = _capture(argv, env=env, timeout_seconds=timeout_seconds, byte_limit=1_000_000, runner=runner, text=True)
    if p.returncode:
        raise Refuse("command_failed_" + Path(argv[0]).name + "_" + str(p.returncode))
    return p.stdout


class Journal:
    def __init__(self, path, manifest_digest):
        self.path = Path(path)
        fd = __import__("os").open(self.path, __import__("os").O_CREAT | __import__("os").O_EXCL | __import__("os").O_WRONLY, 0o600)
        __import__("os").close(fd)
        self.event("STARTED_INCOMPLETE", manifestSha256=manifest_digest)

    def event(self, event, **fields):
        row = {"event": event, "atUtc": datetime.now(timezone.utc).isoformat(), **fields}
        fd = __import__("os").open(self.path, __import__("os").O_APPEND | __import__("os").O_WRONLY)
        with __import__("os").fdopen(fd, "a", encoding="utf-8") as file:
            file.write(json.dumps(row, sort_keys=True) + "\n"); file.flush(); __import__("os").fsync(file.fileno())

    def close(self): pass


def publication_targets(m):
    targets = [(role, "app", m["appRelease"], m["appImmutableTag"], m["repositories"][role]) for role in ROLES]
    if m.get("schema") != APP_ONLY_SCHEMA:
        targets.append(("operator@worker", "operator", m["operatorRelease"], m["operatorImmutableTag"], m["repositories"]["worker"]))
    if m.get("schema")==LOADER_SCHEMA:
        targets.append(("private-storage-loader@worker", "loader", m["loaderRelease"], m["loaderImmutableTag"], m["repositories"]["worker"]))
    return targets


def validate_mode_contract(m):
    """Keep Plan31's seven-target app-only contract disjoint from legacy modes."""
    if not isinstance(m, dict): raise Refuse("manifest_shape")
    if m.get("schema") == APP_ONLY_SCHEMA:
        if m.get("releaseMode") != APP_ONLY_MODE or "operatorRelease" in m or "operatorImmutableTag" in m or "loaderRelease" in m or "loaderImmutableTag" in m:
            raise Refuse("app_only_mode_must_not_bind_operator_or_loader")
        expected={"dockerIndexInspect":1,"dockerPlatformInspect":1,"dockerTag":7,"dockerPush":7,"ecrRepositoryRead":7,"ecrManifestRead":7,"stsIdentityRead":1}
        if m.get("expectedCalls") != expected: raise Refuse("app_only_call_count_contract")
        if not isinstance(m.get("repositories"),dict) or set(m["repositories"]) != set(ROLES): raise Refuse("app_only_repository_role_contract")
        return True
    if m.get("schema") in {SCHEMA, LOADER_SCHEMA}:
        if not isinstance(m.get("operatorRelease"),dict) or "operatorImmutableTag" not in m:
            raise Refuse("legacy_mode_requires_operator_release")
        return True
    raise Refuse("manifest_schema")


def expected_loader_labels_for_release(release):
    return {"org.opencontainers.image.revision":"candidate-context", "org.scholarchain.aux-source-commit":PRIVATE_LOADER_SOURCE_COMMIT, "org.scholarchain.base-app-commit":PRIVATE_LOADER_BASE_APP_COMMIT}


def load_windows_context_helper(aws_binding, project_root):
    helper_path=Path(aws_binding["contextHelperPath"])
    expected=(Path(project_root).resolve() / WINDOWS_CONTEXT_RELATIVE).resolve()
    if helper_path.resolve() != expected or helper_path.is_symlink() or not helper_path.is_file() or aws_binding.get("contextHelperSha256") != WINDOWS_CONTEXT_SHA256 or sha(helper_path) != WINDOWS_CONTEXT_SHA256:
        raise Refuse("windows_context_helper_binding")
    spec=importlib.util.spec_from_file_location("publisher_accepted_windows_context", helper_path)
    if spec is None or spec.loader is None: raise Refuse("windows_context_helper_import")
    module=importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
    if not callable(getattr(module,"windows_env",None)): raise Refuse("windows_context_helper_contract")
    return module


def verify_sdk_runtime(pointer):
    import importlib.metadata
    python = pointer["python"]
    if Path(sys.executable).resolve() != Path(python["path"]).resolve() or sha(Path(sys.executable)) != python["sha256"]: raise Refuse("publisher_python_runtime_binding")
    isolated = Path(pointer["isolatedCrt"]["actualSuccessfulRoot"]).resolve()
    previous=sys.path[:]
    try:
        sys.path.insert(0,str(isolated))
        versions=(importlib.metadata.version("boto3"), importlib.metadata.version("botocore"), importlib.metadata.version("awscrt"))
    except importlib.metadata.PackageNotFoundError: raise Refuse("publisher_sdk_distribution_missing")
    finally: sys.path[:]=previous
    if versions != ("1.43.36", "1.43.36", "0.32.2"): raise Refuse("publisher_sdk_version_binding")
    for module_binding in pointer["sdkModuleBindingsObservedNowNotHistoricalFileHashProof"]:
        module_path=Path(module_binding["path"])
        if not module_path.is_file() or sha(module_path) != module_binding["sha256"]: raise Refuse("publisher_sdk_module_binding")
    manifest_path = Path(pointer["historicalExecuted"]["dependencyManifest"]["path"])
    if not manifest_path.is_file() or sha(manifest_path) != pointer["historicalExecuted"]["dependencyManifest"]["sha256"]: raise Refuse("publisher_sdk_dependency_manifest")
    manifest=load(manifest_path)
    if manifest.get("version") != "0.32.2" or len(manifest.get("files",[])) != pointer["isolatedCrt"]["filesReverifiedNow"]: raise Refuse("publisher_sdk_dependency_manifest_shape")
    root=isolated
    for item in manifest["files"]:
        path=(root / item["path"]).resolve()
        if not path.is_relative_to(root) or not path.is_file() or path.is_symlink() or path.stat().st_size != item["bytes"] or sha(path) != item["sha256"]: raise Refuse("publisher_sdk_dependency_file_binding")
    return root


def resolve_profile_credentials(aws_binding, region, maximum_duration_seconds, project_root=None, session_factory=None):
    """Resolve the approved Windows profile in-process; never serialize credentials."""
    if session_factory is None:
        pointer = load(Path(aws_binding["resolverPointerPath"]))
        dep_root=verify_sdk_runtime(pointer)
        module=load_windows_context_helper(aws_binding, project_root)
        safe_env = module.windows_env(aws_binding["profile"], region, str(Path(aws_binding["resolverPointerPath"]).resolve().parent / "publisher-data"))
        if safe_env.get("AWS_PROFILE") != aws_binding["profile"] or safe_env.get("AWS_REGION") != region or not safe_env.get("USERPROFILE") or not safe_env.get("PATH"):
            raise Refuse("profile_resolver_windows_environment")
        # Botocore reads profile/cache inputs from process environment. Replace it
        # briefly with the already-reviewed allowlisted Windows environment.
        original = dict(__import__("os").environ); original_sys_path=list(sys.path)
        try:
            os.environ.clear(); os.environ.update(safe_env)
            sys.path.insert(0, str(dep_root))
            import awscrt
            if not Path(awscrt.__file__).resolve().is_relative_to(dep_root): raise Refuse("publisher_awscrt_isolated_path")
            import boto3
            if boto3.__version__ != "1.43.36": raise Refuse("publisher_boto3_version")
            session_factory = lambda: boto3.Session(profile_name=aws_binding["profile"], region_name=region)
            session = session_factory()
            credentials = session.get_credentials()
            if credentials is None: raise Refuse("approved_windows_profile_credentials_unavailable")
            frozen = credentials.get_frozen_credentials()
            expiry=getattr(credentials,"_expiry_time",None)
            if expiry is None or expiry.tzinfo is None or (expiry - datetime.now(timezone.utc)).total_seconds() < maximum_duration_seconds + 60: raise Refuse("approved_windows_profile_credential_expiry_bound")
            values = {"accessKeyId":frozen.access_key,"secretAccessKey":frozen.secret_key,"sessionToken":frozen.token}
        except Refuse: raise
        except Exception as exc: raise Refuse("approved_windows_profile_resolution_failed_" + type(exc).__name__)
        finally:
            os.environ.clear(); os.environ.update(original); sys.path[:] = original_sys_path
    else:
        try:
            session = session_factory(); credentials=session.get_credentials()
            if credentials is None: raise Refuse("approved_windows_profile_credentials_unavailable")
            frozen = credentials.get_frozen_credentials(); expiry=getattr(credentials,"_expiry_time",None)
            if expiry is None or expiry.tzinfo is None or (expiry - datetime.now(timezone.utc)).total_seconds() < maximum_duration_seconds + 60: raise Refuse("approved_windows_profile_credential_expiry_bound")
            values = {"accessKeyId":frozen.access_key,"secretAccessKey":frozen.secret_key,"sessionToken":frozen.token}
        except Refuse: raise
        except Exception as exc: raise Refuse("approved_windows_profile_resolution_failed_" + type(exc).__name__)
    if any(not isinstance(v,str) or not v for v in values.values()): raise Refuse("approved_windows_profile_credentials_incomplete")
    return values


def approved_child_os_context(aws_binding, region, project_root):
    """Return only native OS/home fields from the pinned Windows context helper."""
    module = load_windows_context_helper(aws_binding, project_root)
    temp_root = str(Path(aws_binding["resolverPointerPath"]).resolve().parent / "publisher-data")
    approved = module.windows_env(aws_binding["profile"], region, temp_root)
    if (approved.get("AWS_PROFILE") != aws_binding["profile"] or
            approved.get("AWS_REGION") != region or not approved.get("USERPROFILE") or
            not approved.get("PATH")):
        raise Refuse("profile_resolver_windows_environment")
    allowed = ("SystemRoot", "WINDIR", "USERPROFILE", "HOMEDRIVE", "HOMEPATH", "HOME", "APPDATA", "LOCALAPPDATA")
    return {key: approved[key] for key in allowed if key in approved}


def publish(m, docker_path, aws_path, runner=subprocess.run, approval_id=None, approval_sha=None):
    # Login is deliberately not performed here. Require a separately approved,
    # pre-established Docker credential-helper context and never read its store.
    registry = f"{m['account']}.dkr.ecr.{m['region']}.amazonaws.com"
    # Force Docker to use only the specifically approved helper for this registry.
    # This config contains no auths/token fields and avoids default config fallback.
    deadline = time.monotonic() + m["maximumDurationSeconds"]
    expiry = datetime.fromisoformat(m["expiresAtUtc"].replace("Z", "+00:00"))
    ledger_receipt = load(Path(m["cost"]["ledgerPath"]))
    cutoff_field = "cutoffUtc" if "cutoffUtc" in ledger_receipt else "costScopeExpiresUtc"
    cutoff = _utc(ledger_receipt[cutoff_field], "ledger_cutoff" if cutoff_field == "cutoffUtc" else "cost_scope_expiry")
    manifest_digest = hashlib.sha256(json.dumps(m, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    executed = {k: 0 for k in m["expectedCalls"]}
    def bounded_run(action, argv, env=None, role=None):
        if datetime.now(timezone.utc) >= expiry or datetime.now(timezone.utc) >= cutoff:
            journal.event("BOUND_STOP_NO_RETRY", action=action, role=role, reason="approval_or_ledger_expired")
            raise Refuse("approval_or_ledger_expired_no_retry")
        remaining = deadline - time.monotonic()
        if remaining <= 0: raise Refuse("publication_duration_bound_exceeded_no_retry")
        journal.event("COMMAND_STARTED", action=action, role=role)
        try:
            result = run(argv, runner, env, min(120, max(1, int(remaining))))
        except Refuse as exc:
            journal.event("COMMAND_STOPPED", action=action, role=role, reason=str(exc))
            raise
        journal.event("COMMAND_SUCCEEDED", action=action, role=role)
        executed[action] += 1
        return result
    config_dir = tempfile.mkdtemp(prefix="sc-ecr-docker-config-")
    atexit.register(shutil.rmtree, config_dir, ignore_errors=True)
    config_path = Path(config_dir) / "config.json"
    config_path.write_text(json.dumps({"credHelpers": {registry: m["docker"]["credentialHelperName"]}}), encoding="utf-8")
    os = __import__("os")
    env = {k: v for k, v in os.environ.items() if k in {"PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "COMSPEC"}}
    env.update(approved_child_os_context(m["aws"], m["region"], m["operatorSource"]["root"]))
    env["DOCKER_CONFIG"] = config_dir
    env["DOCKER_HOST"] = m["docker"]["endpoint"]
    env["AWS_CONFIG_FILE"] = os.devnull; env["AWS_SHARED_CREDENTIALS_FILE"] = os.devnull
    env["AWS_EC2_METADATA_DISABLED"] = "true"; env["AWS_REGION"] = m["region"]; env["AWS_DEFAULT_REGION"] = m["region"]
    env["AWS_ECR_DISABLE_CACHE"] = "1"
    profile_creds = resolve_profile_credentials(m["aws"], m["region"], m["maximumDurationSeconds"], m["operatorSource"]["root"])
    env["AWS_ACCESS_KEY_ID"] = profile_creds["accessKeyId"]
    env["AWS_SECRET_ACCESS_KEY"] = profile_creds["secretAccessKey"]
    env["AWS_SESSION_TOKEN"] = profile_creds["sessionToken"]
    helper = Path(m["docker"]["credentialHelperPath"])
    if sha(helper) != m["docker"]["credentialHelperSha256"]: raise Refuse("credential_helper_changed")
    env["PATH"] = str(helper.parent) + __import__("os").pathsep + env.get("PATH", "")
    journal = Journal(m["journalPath"], manifest_digest)
    # Verify the fresh resolved profile principal before any Docker command.
    identity = json.loads(bounded_run("stsIdentityRead", [str(aws_path), "sts", "get-caller-identity", "--output", "json"], env))
    if identity.get("Account") != m["account"] or identity.get("Arn") != m["aws"]["expectedPrincipalArn"]: raise Refuse("aws_identity_mismatch")
    app_only=m.get("schema")==APP_ONLY_SCHEMA
    releases = [("app", m["appRelease"], ",".join(ROLES))]
    if not app_only: releases.append(("operator", m["operatorRelease"], "publisher"))
    if m.get("schema")==LOADER_SCHEMA: releases.append(("loader",m["loaderRelease"],"worker"))
    for kind, release, expected_roles in releases:
        descriptor = json.loads(bounded_run("dockerIndexInspect", [str(docker_path), "image", "inspect", release["imageId"], "--format", "{{json .Descriptor}}"], env, kind))
        if descriptor.get("digest") != release["imageId"] or descriptor.get("mediaType") != "application/vnd.oci.image.index.v1+json": raise Refuse("local_" + kind + "_image_index_descriptor_mismatch")
        inspect = json.loads(bounded_run("dockerPlatformInspect", [str(docker_path), "image", "inspect", "--platform", "linux/amd64", release["imageId"], "--format", "{{json .}}"], env, kind))
        leaf = inspect.get("Descriptor", {})
        if leaf.get("digest") != release["platformDigest"] or leaf.get("mediaType") != "application/vnd.oci.image.manifest.v1+json" or inspect.get("Os") != "linux" or inspect.get("Architecture") != "amd64": raise Refuse("local_" + kind + "_platform_leaf_mismatch")
        labels = inspect.get("Config", {}).get("Labels", {})
        if kind == "app":
            if labels.get("org.opencontainers.image.revision") != release["sourceCommit"] or labels.get("io.scholarchain.candidate-content-sha256") != release["candidateContentSha256"] or labels.get("io.scholarchain.production.roles") != expected_roles or labels.get("io.scholarchain.source-kind") != "COMMITTED" or labels.get("io.scholarchain.runtime-kind") != "production-role-candidate": raise Refuse("local_app_provenance_label_mismatch")
        elif kind == "operator":
            expected_operator_labels = expected_operator_labels_for_release(release)
            if not isinstance(labels,dict) or any(labels.get(k) != v for k,v in expected_operator_labels.items()): raise Refuse("local_operator_provenance_label_mismatch")
        else:
            expected_loader_labels=expected_loader_labels_for_release(release)
            if not isinstance(labels,dict) or any(labels.get(k)!=v for k,v in expected_loader_labels.items()): raise Refuse("local_loader_provenance_label_mismatch")
        if type(inspect.get("Size")) is not int or inspect["Size"] > m["maximumImageBytes"]: raise Refuse(kind + "_image_size_bound")
    verified_repositories = set()
    verified = []
    for target, kind, release, immutable_tag, repo_uri in publication_targets(m):
        destination = repo_uri + ":" + immutable_tag
        repo = repo_uri.split("/", 1)[1]
        if repo not in verified_repositories:
            repo_out = bounded_run("ecrRepositoryRead", [str(aws_path), "ecr", "describe-repositories", "--registry-id", m["account"], "--region", m["region"], "--repository-names", repo, "--output", "json"], env, target)
            repos = json.loads(repo_out).get("repositories", [])
            if len(repos) != 1 or repos[0].get("repositoryUri") != repo_uri or repos[0].get("imageTagMutability") != "IMMUTABLE": raise Refuse("repository_identity_or_immutable_policy_" + target)
            verified_repositories.add(repo)
        bounded_run("dockerTag", [str(docker_path), "tag", release["imageId"], destination], env, target)
        bounded_run("dockerPush", [str(docker_path), "push", destination], env, target)
        out = bounded_run("ecrManifestRead", [str(aws_path), "ecr", "batch-get-image", "--registry-id", m["account"], "--region", m["region"], "--repository-name", repo, "--image-ids", "imageTag=" + immutable_tag, "--output", "json"], env, target)
        result = json.loads(out); images = result.get("images", [])
        if len(images) != 1 or images[0].get("imageId", {}).get("imageTag") != immutable_tag: raise Refuse("remote_readback_shape_" + target)
        image = images[0]; manifest_bytes = image.get("imageManifest", "").encode("utf-8"); digest = image.get("imageId", {}).get("imageDigest")
        if not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest) or hashlib.sha256(manifest_bytes).hexdigest() != digest.split(":", 1)[1] or digest != release["imageId"]: raise Refuse("remote_index_digest_or_manifest_hash_" + target)
        parsed = json.loads(manifest_bytes)
        if parsed.get("schemaVersion") != 2 or parsed.get("mediaType") != "application/vnd.oci.image.index.v1+json" or not isinstance(parsed.get("manifests"), list): raise Refuse("remote_image_index_shape_" + target)
        matching = [item for item in parsed["manifests"] if item.get("digest") == release["platformDigest"] and item.get("platform") == {"architecture":"amd64", "os":"linux"}]
        if len(matching) != 1: raise Refuse("remote_linux_amd64_leaf_mismatch_" + target)
        verified.append({"target":target,"kind":kind,"repository":repo_uri,"immutableTag":immutable_tag,"imageIndexDigest":digest,"platformLeafDigest":release["platformDigest"]})
        journal.event("TARGET_VERIFIED", target=target, kind=kind, imageDigest=digest)
    expected_ref_count=7 if m.get("schema")==APP_ONLY_SCHEMA else (9 if m.get("schema")==LOADER_SCHEMA else 8)
    if len(verified) != expected_ref_count or len({x["repository"] for x in verified}) != 7 or len({(x["repository"],x["immutableTag"]) for x in verified}) != expected_ref_count: raise Refuse("reference_repository_closure")
    if executed != m["expectedCalls"]: raise Refuse("executed_call_count_mismatch")
    if datetime.now(timezone.utc) >= expiry or datetime.now(timezone.utc) >= cutoff or time.monotonic() >= deadline: raise Refuse("approval_ledger_or_duration_expired_before_receipt")
    result = {"schema":"scholarchain.ecr-publication-receipt.app-only-plan31.v1" if app_only else ("scholarchain.ecr-publication-receipt.v11" if m.get("schema")==LOADER_SCHEMA else ("scholarchain.ecr-publication-receipt.v10" if "phase15RuntimeSourceRevision" in m["operatorRelease"] else "scholarchain.ecr-publication-receipt.v9")), "status":"PUBLISHED_AND_READBACK_VERIFIED", "releaseMode":m["releaseMode"], "account":m["account"], "region":m["region"], "appProfile":m["appRelease"]["profile"], "appModelDescriptor":m["appRelease"]["modelDescriptor"], "appQualificationMode":load(Path(m["appRelease"]["qualificationPath"]))["status"], "appRelease":{k:m["appRelease"][k] for k in ("imageId","platformDigest","sourceCommit","candidateContentSha256","sourceManifestSha256","qualificationSha256")}, "repositories":m["repositories"], "appImmutableTag":m["appImmutableTag"], "references":verified, "manifestSha256":manifest_digest, "requestSha256":m["requestSha256"], "approvalId":approval_id, "approvalSha256":approval_sha, "operatorBaseCommit":m["operatorSource"]["baseCommit"], "operatorCommit":m["operatorSource"]["commit"], "operatorTree":m["operatorSource"]["tree"], "operatorLogicalPath":m["operatorSource"]["logicalPath"], "operatorPublisherSha256":m["operatorSource"]["publisherSha256"], "journalPath":str(m["journalPath"]), "commandBounds":m["expectedCalls"], "networkExposure":m["networkExposure"], "costBounds":m["cost"]}
    if app_only:
        result.update({"publicationMode":"APP_ONLY_SEVEN_ROLE_TAGS", "publisherSource":m["operatorSource"], "operatorRelease":None, "operatorQualificationMode":None, "operatorImmutableTag":None, "operatorBaseCommit":None, "operatorCommit":None, "operatorTree":None, "operatorLogicalPath":None, "operatorPublisherSha256":None})
    else:
        operator_receipt_fields=("imageId","platformDigest","sourceCommit","sourceTree","runtimeSourceManifestSha256","runtimeSourceContentSha256","awsCliSha256","gitSha256","baseAppImage","imageManifestSha256","qualificationSha256")
        if "phase15RuntimeSourceRevision" in m["operatorRelease"]: operator_receipt_fields += ("phase15RuntimeSourceRevision",)
        result.update({"operatorQualificationMode":load(Path(m["operatorRelease"]["qualificationPath"]))["status"], "operatorRelease":{k:m["operatorRelease"][k] for k in operator_receipt_fields}, "operatorImmutableTag":m["operatorImmutableTag"]})
    if m.get("schema")==LOADER_SCHEMA:
        result["loaderArtifact"]={"kind":"private-storage-loader","sourceCommit":PRIVATE_LOADER_SOURCE_COMMIT,"baseAppCommit":PRIVATE_LOADER_BASE_APP_COMMIT,"baseAppImageIndexDigest":PRIVATE_LOADER_BASE_APP_INDEX,"imageIndexDigest":PRIVATE_LOADER_INDEX,"platformLeafDigest":PRIVATE_LOADER_LEAF,"driverJarSha256":PRIVATE_LOADER_JAR,"entrypointSha256":PRIVATE_LOADER_ENTRYPOINT,"classpathSha256":PRIVATE_LOADER_CLASSPATH,"artifactAcceptanceSha256":m["loaderRelease"]["coordinatorAcceptanceSha256"]}
    if not app_only and "phase15RuntimeSourceRevision" in m["operatorRelease"]:
        result.update(_operator_v3_external_bindings(m["operatorRelease"]))
    receipt_path = Path(m["receiptPath"])
    fd = __import__("os").open(receipt_path, __import__("os").O_CREAT | __import__("os").O_EXCL | __import__("os").O_WRONLY, 0o600)
    with __import__("os").fdopen(fd, "w", encoding="utf-8") as receipt_file:
        receipt_file.write(json.dumps(result, sort_keys=True) + "\n"); receipt_file.flush(); __import__("os").fsync(receipt_file.fileno())
    journal.event("COMPLETE", verifiedReferences=len(verified), receiptSha256=sha(receipt_path)); journal.close()
    return result


def main(argv=None, runner=subprocess.run, git_runner=subprocess.run):
    p = argparse.ArgumentParser()
    p.add_argument("--manifest", type=Path, required=True); p.add_argument("--approval", type=Path)
    p.add_argument("--approval-sha256"); p.add_argument("--execute", action="store_true")
    p.add_argument("--docker", type=Path, required=True); p.add_argument("--aws", type=Path, required=True); p.add_argument("--git", type=Path, required=True)
    a = p.parse_args(argv)
    try:
        m = load(a.manifest)
        if not a.execute:
            validate_tools(m, a.docker, a.aws, a.git)
            validate_manifest(m, a.git, git_runner)
            print(json.dumps({"status": "VALIDATE_ONLY", "roles": list(ROLES), "account": m["account"], "region": m["region"], "effects": 0}))
            return 0
        if not a.approval or not a.approval_sha256: raise Refuse("execute_requires_exact_human_approval")
        approval_bytes = a.approval.read_bytes(); approval = json.loads(approval_bytes)
        validate(m, approval, hashlib.sha256(approval_bytes).hexdigest(), a.approval_sha256, a.docker, a.aws, a.git, git_runner)
        receipt = publish(m, a.docker, a.aws, runner, approval["approvalId"], hashlib.sha256(approval_bytes).hexdigest())
        print(json.dumps(receipt, sort_keys=True)); return 0
    except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as e:
        print("REFUSED: " + (str(e) if isinstance(e, Refuse) else type(e).__name__), file=sys.stderr); return 2


if __name__ == "__main__": raise SystemExit(main())
