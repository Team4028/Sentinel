import os
import hashlib
from pathlib import Path
import secrets
import shutil
import traceback
from typing import Any, Callable, Generator, Iterator
import base64
import requests
from datetime import date
import re
import json
import time
import logging
from jsonschema import Draft7Validator
from cryptography import x509
from cryptography.x509.oid import NameOID
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from datetime import datetime, timedelta, UTC
import asyncio


logger = logging.getLogger(__name__)

### TODO: make namespaces (classes) to organize these

type Supplier[T] = Callable[[], T]

class PathUtils:
    grafana_dashboard_posix_root = "/var/lib/grafana/dashboards"

    class FileSet:
        def __init__(self, origin_path: Path):

            # data processing
            self.origin_path = origin_path
            self.data_in_file = Path(origin_path, "datain", "data_in.csv")
            self.data_out_file = Path(origin_path, 'dataout', "output.csv")
            self.data_db = Path(origin_path, 'dataout', 'sentinel.db')
            self.other_metrics = Path(origin_path, 'dataout', 'other-metrics.json')
            self.pit_scouting_data = Path(origin_path, "dataout", "output.csv-pit-scouting.csv")
            self.auton_scouting_data = Path(origin_path, "dataout", "output.csv-auton-scouting.csv")

            # config
            self.config_schema = Path(origin_path, "config", "schema.json")
            self.config_file = Path(origin_path, "src", "sentinel", "config", "app-config.json")

            # Secrets and cache
            self.login_db = Path(origin_path, "secrets", "logins.db")
            self.admin_file = Path(origin_path, "secrets", "admin.txt")
            self.viewer_file = Path(origin_path, "secrets", "viewer.txt")
            self.tba_file = Path(origin_path, "secrets", "tba.txt")
            self.last_event_cache = Path(origin_path, "last_loaded_event_key.txt")
            self.https_key = Path(origin_path, "secrets", "sentinel-key.pem")
            self.cert = Path(origin_path, "secrets", "certinel.pem")
        
        def relative_to_origin(self, *paths: str | Path):
            if len(paths) == 1 and isinstance(paths[0], Path): return self.origin_path / paths[0]
            return self.origin_path / Path(*paths)
        
        def search(self, search_pattern: str, *subpath) -> Iterator[Path]:
            if not subpath or len(subpath) == 0:
                return Path(self.origin_path).glob(search_pattern)
            return (self.origin_path / Path(*subpath)).glob(search_pattern)

        def set_origin(self, origin_path: Path):
            self.__init__(origin_path)

    file_set = FileSet(Path('.'))

    search = file_set.search
    relative_to_origin = file_set.relative_to_origin


def can_cast(x: Any, _type: type) -> bool:
    try:
        _type(x)
        return True
    except:
        return False

def generate_ssl_sign() -> None:
    """ useless? """
    domains = ["sentinel.beaksquad.dev", "localhost"]
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = issuer = x509.Name(
        [
            x509.NameAttribute(NameOID.COUNTRY_NAME, "US"),
            x509.NameAttribute(NameOID.STATE_OR_PROVINCE_NAME, "Ohio"),
            x509.NameAttribute(NameOID.LOCALITY_NAME, "Local"),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, "FRC 4028 The Beak Squad"),
            x509.NameAttribute(NameOID.ORGANIZATIONAL_UNIT_NAME, "Robotics"),
            x509.NameAttribute(NameOID.COMMON_NAME, domains[0]),
        ]
    )

    san = x509.SubjectAlternativeName([x509.DNSName(d) for d in domains])

    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(datetime.now(UTC))
        .not_valid_after(datetime.now(UTC) + timedelta(days=365))
        .add_extension(san, critical=False)
        .sign(key, hashes.SHA256())
    )

    with open(PathUtils.file_set.https_key, "wb") as w:
        w.write(
            key.private_bytes(
                encoding=serialization.Encoding.PEM,
                format=serialization.PrivateFormat.TraditionalOpenSSL,
                encryption_algorithm=serialization.NoEncryption(),
            )
        )

    with open(PathUtils.file_set.cert, "wb") as w:
        w.write(cert.public_bytes(serialization.Encoding.PEM))


def safer_replace(src, dest) -> None:
    """os.replace dies sometimes"""
    with open(src, "rb") as fsrc, open(dest, "wb") as fdest:
        shutil.copyfileobj(fsrc, fdest)
        fdest.flush()
        os.fsync(fdest.fileno())

    os.remove(src)


def has_internet() -> bool:
    """pings google for 10 seconds and returns whether it's okay"""
    try:
        res = requests.get("https://8.8.8.8", timeout=10)  # ping google
    except Exception:
        return False
    return res.ok

def tba_health() -> bool:
    """pings tba for 10 seconds and returns whether it's okay"""
    try:
        res = requests.get("https://www.thebluealliance.com", timeout=10)  # ping tba
    except Exception:
        return False
    return res.ok

def test_tba_key(self) -> bool:
        """pings tba/api/v3/status with the key given to see if the key is good"""
        if self.tba_key == None or self.tba_key.strip() == "":  # dont bother testing an empty key
            return False
        if not tba_health():
            raise Exception("Error testing tba key: no wifi")
        # use time.time to force a refresh of the server and prevent caches from accepting junk keys
        response = requests.get(
            f"https://www.thebluealliance.com/api/v3/status?_={int(time.time()*1_000)}",
            timeout=20,
            headers={
                "X-TBA-Auth-Key": self.tba_key,
                "Cache-Control": "no-store, no-cache, max-age=0",
                "Pragma": "no-cache",
            },
        )  # ping tba api
        if response.status_code == 401:
            return False
        elif response.status_code == 200 or response.status_code == 304:
            return True
        raise Exception(
            f"Error testing tba key: unexpected reseponse {response.status_code}: {response.text}"
        )

def yaml_check_schema_raise_errors(yamldata) -> None:
    with open(PathUtils.file_set.config_schema, "r") as f:
        schema = json.load(f)
    validator = Draft7Validator(schema)
    errors = sorted(validator.iter_errors(yamldata), key=lambda e: e.path)
    if errors:
        messages = [f"{list(e.path)}: {e.message}" for e in errors]
        raise Exception(f"Schema validation failed:\n{'\n'.join(messages)}")


def get_tasks_snapshot(loop=None) -> dict:
    """
    Returns a snapshot of all asyncio tasks without blocking.
    Can be called from synchronous code.
    """
    loop = loop or asyncio.get_running_loop()
    tasks_info = {}

    for task in asyncio.all_tasks(loop=loop):
        task_info = {
            "done": task.done(),
            "stack": [line.strip() for stack in task.get_stack(limit=1) for line in traceback.format_stack(stack)]
        }
        tasks_info[task.get_name()] = task_info

    return tasks_info


def clear_pictures() -> None:
    shutil.rmtree("photos")
    os.makedirs("photos", exist_ok=True)


def invert_jeson(jeson: dict) -> dict:
    result = {}
    for k, k2 in jeson.items():
        for k21, k22 in k2.items():
            result.setdefault(k21, {})[k] = k22
    return result

def get_num_team_pics(team, photo_dir) -> int:
    return len(list(
        Path(photo_dir).glob(
            f"{team}*.*"
        )
    ))
    
def get_tba_events(key, year, team) -> list[dict]:
    logger.info(f"Fetch: https://www.thebluealliance.com/api/v3/team/frc{team}/events/{year}")
    json = requests.get(f"https://www.thebluealliance.com/api/v3/team/frc{team}/events/{year}", timeout=20, headers={
        "X-TBA-Auth-Key": key
    }).json()
    events = []
    if json:
        for event in json:
            events.append({
                "name": event["name"],
                "key": event["key"],
                "city": event["city"],
                "state": event["state_prov"],
                "start": event["start_date"],
                "end": event["end_date"],
                "short": event["short_name"],
                "week": event["week"]
            })
    return events

def is_iterable(x: Any) -> bool:
        try:
            iter(x)
            return True
        except TypeError:
            return False


def read_secrets() -> tuple[str, str, str]:
    """Reads the different secrets of the repo: admin creds, flask secret key, and tba auth key in that order"""

    if os.path.exists(PathUtils.file_set.admin_file):
        with open(PathUtils.file_set.admin_file, "r") as r:
            key = r.readline().strip()
    else:
        key = secrets.token_hex(32)

    if os.path.exists(PathUtils.file_set.tba_file):
        with open(PathUtils.file_set.tba_file, "r") as f:
            auth_key = f.readline().strip()
            tba_hmac = f.readline().strip()
    else:
        auth_key, tba_hmac = "", ""

    return (key, auth_key, tba_hmac)


def set_auth_key(key: str) -> None:
    """sets the tba key to `key`"""
    hmac_old = ""
    if os.path.exists(PathUtils.file_set.tba_file):
        with open(PathUtils.file_set.tba_file, 'r') as r:
            lines = r.readlines()
            if len(lines) > 1:
                hmac_old = lines[1].strip()
    with open(PathUtils.file_set.tba_file, "w") as w:
        w.write(f"{key}\n{hmac_old}")

def set_tba_whook_key(hmac: str) -> None:
    key_old = ""
    if os.path.exists(PathUtils.file_set.tba_file):
        with open(PathUtils.file_set.tba_file, 'r') as r:
            lines = r.readlines()
            if len(lines) > 0:
                key_old = lines[0].strip()
    with open(PathUtils.file_set.tba_file, 'w') as w:
        w.write(f"{key_old}\n{hmac}")


def data_in_exists() -> bool:
    """checks whether the data_in file exists for `app` based on its config"""
    return os.path.exists(
        PathUtils.file_set.data_in_file
    )

def line_str_hash(row: str) -> str:
    """Hashes a line of text with sha256"""
    return hashlib.sha256(row.encode("utf-8")).hexdigest()


def stream(file) -> Generator[bytes, Any, None]:
    """Return a stream which reads a file in chunks; used for downloading in case files get big"""
    with open(file, "rb") as r:
        while chunk := r.read(8192):
            yield chunk


def exception_format(e: Exception) -> str:  # bruh
    """Gets the stack frame where the exception ACTUALLY occured (deepest frame not in a dependecy)"""
    tb = traceback.extract_tb(e.__traceback__)
    _err = []
    for f in tb:
        if ".venv" not in f:
            _err.append(tb.format_frame_summary(f))
    return f"\n{"".join(_err)}\n{type(e).__name__}: {e}"
