
from __future__ import annotations

import boto3
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
import copy
import json
import logging
import os
import secrets
import threading
import uuid

from flask import (
    Flask,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.middleware.proxy_fix import ProxyFix
from werkzeug.security import check_password_hash, generate_password_hash

# Load environment variables FIRST
load_dotenv()


# ---------------- AWS CONNECTION ----------------

AWS_REGION = os.getenv("AWS_REGION", "ap-southeast-2")
SNS_REGION = os.getenv("SNS_REGION", "ap-southeast-2")

dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
sns_client = boto3.client("sns", region_name=SNS_REGION)
sts_client = boto3.client("sts", region_name=AWS_REGION)

# Legacy table handles retained for compatibility with existing code.
users_table = dynamodb.Table(os.getenv("DDB_USERS_TABLE", "BloodBridge_Users"))
data_table = dynamodb.Table("donor_usr")

def _normalize_sns_topic_arn(arn: str) -> str:
    """Ensure an SNS Topic ARN (6 colon-separated parts) even if a Subscription ARN (7 parts) is provided."""
    cleaned = (arn or "").strip()
    parts = cleaned.split(":")
    if len(parts) == 7 and parts[0] == "arn" and parts[2] == "sns":
        return ":".join(parts[:6])
    return cleaned


SNS_TOPIC_ARN = _normalize_sns_topic_arn(
    os.getenv(
        "SNS_TOPIC_ARN",
        "arn:aws:sns:ap-southeast-2:658788132508:Blooddonor",
    )
)

# ---------------------------------------------------------------------------
# Application Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__)
app.secret_key = os.getenv("SECRET_KEY") or secrets.token_hex(32)

# Support Nginx HTTPS reverse proxy headers on Amazon EC2
app.wsgi_app = ProxyFix(app.wsgi_app, x_for=1, x_proto=1, x_host=1, x_port=1)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("bloodbridge")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
LOCAL_DB_PATH = os.getenv("BLOODBRIDGE_LOCAL_DB", os.path.join(BASE_DIR, "bloodbridge_data.json"))
LOCAL_DB_LOCK = threading.Lock()

TABLE_NAMES = {
    "users": os.getenv("DDB_USERS_TABLE", "BloodBridge_Users"),
    "inventory": os.getenv("DDB_INVENTORY_TABLE", "BloodBridge_Inventory"),
    "requests": os.getenv("DDB_REQUESTS_TABLE", "BloodBridge_BloodRequests"),
    "schedules": os.getenv("DDB_SCHEDULES_TABLE", "BloodBridge_DonorSchedules"),
}

BLOOD_GROUPS = ["A+", "A-", "B+", "B-", "AB+", "AB-", "O+", "O-"]

# Real ABO + Rh Blood Compatibility Matrix (Recipient -> Compatible Donor Groups)
COMPATIBLE_DONOR_GROUPS = {
    "O-": ["O-"],
    "O+": ["O-", "O+"],
    "A-": ["O-", "A-"],
    "A+": ["O-", "O+", "A-", "A+"],
    "B-": ["O-", "B-"],
    "B+": ["O-", "O+", "B-", "B+"],
    "AB-": ["O-", "A-", "B-", "AB-"],
    "AB+": ["O-", "O+", "A-", "A+", "B-", "B+", "AB-", "AB+"],
}

COMPATIBLE_RECIPIENT_GROUPS = {
    donor: [rec for rec, donors in COMPATIBLE_DONOR_GROUPS.items() if donor in donors]
    for donor in BLOOD_GROUPS
}

DONATION_TYPES = [
    "Whole Blood",
    "Platelets",
    "Double Red Cells",
    "Plasma",
]

TIME_SLOTS = [
    "08:30 AM - 10:30 AM",
    "11:00 AM - 01:00 PM",
    "02:00 PM - 04:00 PM",
    "04:30 PM - 06:30 PM",
]

DONATION_CENTERS = [
    "BloodBridge Central Bank",
    "City General Hospital Blood Unit",
    "Metro Red Cross Center",
    "Harborview Trauma Blood Hub",
]

WHOLE_BLOOD_COOLDOWN_DAYS = 56

def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def today_str() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def normalize_decimals(obj):
    """Recursively convert DynamoDB Decimal values to int or float for templates/JSON."""
    if isinstance(obj, list):
        return [normalize_decimals(i) for i in obj]
    if isinstance(obj, dict):
        return {k: normalize_decimals(v) for k, v in obj.items()}
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    return obj


def _detect_storage_mode() -> str:
    if os.getenv("BLOODBRIDGE_DEMO_MODE", "").lower() == "true":
        return "local"
    configured = os.getenv("BLOODBRIDGE_STORAGE", "auto").strip().lower()
    if configured in ("aws", "local"):
        return configured
    # Auto-detect AWS DynamoDB availability once on startup
    try:
        creds = boto3.Session().get_credentials()
        if creds is None:
            return "local"
        boto3.client("dynamodb", region_name=AWS_REGION).describe_table(
            TableName=TABLE_NAMES["users"]
        )
        return "aws"
    except Exception:
        return "local"


STORAGE_MODE = _detect_storage_mode()
logger.info("BloodBridge storage mode initialized: %s", STORAGE_MODE.upper())


def is_local_mode() -> bool:
    return STORAGE_MODE == "local"


# ---------------------------------------------------------------------------
# Predefined Sample Dataset (Donors, Admin, Recipient, Inventory, Requests, Schedules)
# ---------------------------------------------------------------------------
def build_sample_dataset() -> dict:
    now = utc_now_iso()
    tomorrow = (datetime.now(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%d")
    in_3_days = (datetime.now(timezone.utc) + timedelta(days=3)).strftime("%Y-%m-%d")
    past_70_days = (datetime.now(timezone.utc) - timedelta(days=70)).strftime("%Y-%m-%d")
    past_20_days = (datetime.now(timezone.utc) - timedelta(days=20)).strftime("%Y-%m-%d")
    past_90_days = (datetime.now(timezone.utc) - timedelta(days=90)).strftime("%Y-%m-%d")

    users = {
        "admin@bloodbridge.org": {
            "user_id": "usr-admin-001",
            "email": "admin@bloodbridge.org",
            "full_name": "Dr. Maya Lin",
            "password_hash": generate_password_hash("Admin@123"),
            "role": "admin",
            "blood_group": "O+",
            "phone": "+1-555-0100",
            "city": "Seattle",
            "is_available": False,
            "age": 38,
            "last_donation_date": "",
            "donation_count": 0,
            "created_at": "2026-01-10 09:00:00 UTC",
        },
        "donor@bloodbridge.org": {
            "user_id": "usr-donor-002",
            "email": "donor@bloodbridge.org",
            "full_name": "Alex Rivera",
            "password_hash": generate_password_hash("Donor@123"),
            "role": "donor",
            "blood_group": "O-",
            "phone": "+1-555-0142",
            "city": "Seattle",
            "is_available": True,
            "age": 29,
            "last_donation_date": past_70_days,
            "donation_count": 6,
            "created_at": "2026-01-12 10:15:00 UTC",
        },
        "priya.sharma@bloodbridge.org": {
            "user_id": "usr-donor-003",
            "email": "priya.sharma@bloodbridge.org",
            "full_name": "Priya Sharma",
            "password_hash": generate_password_hash("Donor@123"),
            "role": "donor",
            "blood_group": "A+",
            "phone": "+1-555-0164",
            "city": "Bellevue",
            "is_available": True,
            "age": 26,
            "last_donation_date": past_90_days,
            "donation_count": 4,
            "created_at": "2026-02-04 11:30:00 UTC",
        },
        "marcus.chen@bloodbridge.org": {
            "user_id": "usr-donor-004",
            "email": "marcus.chen@bloodbridge.org",
            "full_name": "Marcus Chen",
            "password_hash": generate_password_hash("Donor@123"),
            "role": "donor",
            "blood_group": "B+",
            "phone": "+1-555-0178",
            "city": "Seattle",
            "is_available": True,
            "age": 33,
            "last_donation_date": "",
            "donation_count": 2,
            "created_at": "2026-02-18 13:00:00 UTC",
        },
        "elena.volkov@bloodbridge.org": {
            "user_id": "usr-donor-005",
            "email": "elena.volkov@bloodbridge.org",
            "full_name": "Elena Volkov",
            "password_hash": generate_password_hash("Donor@123"),
            "role": "donor",
            "blood_group": "A-",
            "phone": "+1-555-0183",
            "city": "Tacoma",
            "is_available": True,
            "age": 31,
            "last_donation_date": past_70_days,
            "donation_count": 5,
            "created_at": "2026-03-01 08:45:00 UTC",
        },
        "david.kim@bloodbridge.org": {
            "user_id": "usr-donor-006",
            "email": "david.kim@bloodbridge.org",
            "full_name": "David Kim",
            "password_hash": generate_password_hash("Donor@123"),
            "role": "donor",
            "blood_group": "O+",
            "phone": "+1-555-0155",
            "city": "Redmond",
            "is_available": False,
            "age": 27,
            "last_donation_date": past_20_days,
            "donation_count": 3,
            "created_at": "2026-03-14 16:20:00 UTC",
        },
        "sophia.brooks@bloodbridge.org": {
            "user_id": "usr-donor-007",
            "email": "sophia.brooks@bloodbridge.org",
            "full_name": "Sophia Brooks",
            "password_hash": generate_password_hash("Donor@123"),
            "role": "donor",
            "blood_group": "AB+",
            "phone": "+1-555-0129",
            "city": "Seattle",
            "is_available": True,
            "age": 35,
            "last_donation_date": past_90_days,
            "donation_count": 8,
            "created_at": "2026-04-02 12:10:00 UTC",
        },
        "recipient@bloodbridge.org": {
            "user_id": "usr-rec-008",
            "email": "recipient@bloodbridge.org",
            "full_name": "Jordan Patel",
            "password_hash": generate_password_hash("Recipient@123"),
            "role": "recipient",
            "blood_group": "A+",
            "phone": "+1-555-0199",
            "city": "Seattle",
            "is_available": False,
            "age": 41,
            "last_donation_date": "",
            "donation_count": 0,
            "created_at": "2026-01-15 14:30:00 UTC",
        },
    }

    inventory = {
        "A+": {"blood_group": "A+", "units_available": 16, "min_threshold": 5, "last_updated": now, "updated_by": "admin@bloodbridge.org"},
        "A-": {"blood_group": "A-", "units_available": 4, "min_threshold": 5, "last_updated": now, "updated_by": "admin@bloodbridge.org"},
        "B+": {"blood_group": "B+", "units_available": 12, "min_threshold": 5, "last_updated": now, "updated_by": "admin@bloodbridge.org"},
        "B-": {"blood_group": "B-", "units_available": 2, "min_threshold": 5, "last_updated": now, "updated_by": "admin@bloodbridge.org"},
        "AB+": {"blood_group": "AB+", "units_available": 9, "min_threshold": 4, "last_updated": now, "updated_by": "admin@bloodbridge.org"},
        "AB-": {"blood_group": "AB-", "units_available": 2, "min_threshold": 4, "last_updated": now, "updated_by": "admin@bloodbridge.org"},
        "O+": {"blood_group": "O+", "units_available": 21, "min_threshold": 8, "last_updated": now, "updated_by": "admin@bloodbridge.org"},
        "O-": {"blood_group": "O-", "units_available": 3, "min_threshold": 6, "last_updated": now, "updated_by": "admin@bloodbridge.org"},
    }

    requests_data = {
        "req-1001": {
            "request_id": "req-1001",
            "recipient_email": "recipient@bloodbridge.org",
            "recipient_name": "Jordan Patel",
            "patient_name": "Ward 4 Trauma Patient",
            "blood_group": "O-",
            "units_needed": 2,
            "urgency": "Emergency",
            "hospital_name": "Harborview Trauma Center",
            "city": "Seattle",
            "contact_phone": "+1-555-0199",
            "needed_by": tomorrow,
            "status": "Pending",
            "matched_donor_email": "",
            "matched_donor_name": "",
            "notes": "Immediate universal red cell standby required in OR-2.",
            "timeline": [
                {"status": "Pending", "timestamp": now, "actor": "recipient@bloodbridge.org", "note": "Emergency blood request submitted."}
            ],
            "created_at": now,
            "updated_at": now,
        },
        "req-1002": {
            "request_id": "req-1002",
            "recipient_email": "recipient@bloodbridge.org",
            "recipient_name": "Jordan Patel",
            "patient_name": "Elena Garcia",
            "blood_group": "A+",
            "units_needed": 2,
            "urgency": "Urgent",
            "hospital_name": "Overlake Medical Center",
            "city": "Bellevue",
            "contact_phone": "+1-555-0199",
            "needed_by": in_3_days,
            "status": "Matched",
            "matched_donor_email": "priya.sharma@bloodbridge.org",
            "matched_donor_name": "Priya Sharma",
            "notes": "Pre-operative orthopedic transfusion.",
            "timeline": [
                {"status": "Pending", "timestamp": "2026-12-14 14:10:00 UTC", "actor": "recipient@bloodbridge.org", "note": "Request submitted."},
                {"status": "Matched", "timestamp": "2026-12-14 15:20:00 UTC", "actor": "admin@bloodbridge.org", "note": "Matched with compatible donor Priya Sharma (A+, Bellevue)."},
            ],
            "created_at": "2026-12-14 14:10:00 UTC",
            "updated_at": "2026-12-14 15:20:00 UTC",
        },
        "req-1003": {
            "request_id": "req-1003",
            "recipient_email": "recipient@bloodbridge.org",
            "recipient_name": "Jordan Patel",
            "patient_name": "Liam Vance",
            "blood_group": "B+",
            "units_needed": 1,
            "urgency": "Normal",
            "hospital_name": "Swedish Medical Center",
            "city": "Seattle",
            "contact_phone": "+1-555-0199",
            "needed_by": in_3_days,
            "status": "Approved",
            "matched_donor_email": "marcus.chen@bloodbridge.org",
            "matched_donor_name": "Marcus Chen",
            "notes": "Routine oncology hematology support.",
            "timeline": [
                {"status": "Pending", "timestamp": "2026-12-13 09:00:00 UTC", "actor": "recipient@bloodbridge.org", "note": "Request submitted."},
                {"status": "Approved", "timestamp": "2026-12-13 11:30:00 UTC", "actor": "admin@bloodbridge.org", "note": "Approved from BloodBridge inventory reserve."},
            ],
            "created_at": "2026-12-13 09:00:00 UTC",
            "updated_at": "2026-12-13 11:30:00 UTC",
        },
        "req-1004": {
            "request_id": "req-1004",
            "recipient_email": "recipient@bloodbridge.org",
            "recipient_name": "Jordan Patel",
            "patient_name": "Nora Hayes",
            "blood_group": "AB+",
            "units_needed": 1,
            "urgency": "Normal",
            "hospital_name": "UW Medical Center",
            "city": "Seattle",
            "contact_phone": "+1-555-0199",
            "needed_by": today_str(),
            "status": "Fulfilled",
            "matched_donor_email": "sophia.brooks@bloodbridge.org",
            "matched_donor_name": "Sophia Brooks",
            "notes": "Completed and dispatched via BloodBridge courier.",
            "timeline": [
                {"status": "Pending", "timestamp": "2026-12-11 10:00:00 UTC", "actor": "recipient@bloodbridge.org", "note": "Request submitted."},
                {"status": "Approved", "timestamp": "2026-12-11 10:45:00 UTC", "actor": "admin@bloodbridge.org", "note": "Approved by blood bank."},
                {"status": "Fulfilled", "timestamp": "2026-12-11 13:15:00 UTC", "actor": "admin@bloodbridge.org", "note": "1 unit AB+ dispatched and inventory updated."},
            ],
            "created_at": "2026-12-11 10:00:00 UTC",
            "updated_at": "2026-12-11 13:15:00 UTC",
        },
    }

    schedules_data = {
        "sch-2001": {
            "schedule_id": "sch-2001",
            "donor_email": "donor@bloodbridge.org",
            "donor_name": "Alex Rivera",
            "blood_group": "O-",
            "donation_type": "Whole Blood",
            "donation_date": tomorrow,
            "time_slot": "08:30 AM - 10:30 AM",
            "center_name": "BloodBridge Central Bank",
            "city": "Seattle",
            "status": "Scheduled",
            "eligibility_confirmed": True,
            "notes": "Priority O- universal donor slot.",
            "created_at": now,
        },
        "sch-2002": {
            "schedule_id": "sch-2002",
            "donor_email": "priya.sharma@bloodbridge.org",
            "donor_name": "Priya Sharma",
            "blood_group": "A+",
            "donation_type": "Platelets",
            "donation_date": in_3_days,
            "time_slot": "11:00 AM - 01:00 PM",
            "center_name": "Metro Red Cross Center",
            "city": "Bellevue",
            "status": "Scheduled",
            "eligibility_confirmed": True,
            "notes": "Linked with Bellevue surgical standby.",
            "created_at": now,
        },
        "sch-2003": {
            "schedule_id": "sch-2003",
            "donor_email": "elena.volkov@bloodbridge.org",
            "donor_name": "Elena Volkov",
            "blood_group": "A-",
            "donation_type": "Whole Blood",
            "donation_date": past_70_days,
            "time_slot": "02:00 PM - 04:00 PM",
            "center_name": "City General Hospital Blood Unit",
            "city": "Tacoma",
            "status": "Completed",
            "eligibility_confirmed": True,
            "notes": "Completed smoothly (+1 unit added).",
            "created_at": "2026-10-01 09:00:00 UTC",
        },
    }

    return {
        "users": users,
        "inventory": inventory,
        "requests": requests_data,
        "schedules": schedules_data,
    }


# ---------------------------------------------------------------------------
# Local Persistent JSON Store Helpers
# ---------------------------------------------------------------------------
def _load_local_db() -> dict:
    with LOCAL_DB_LOCK:
        if not os.path.exists(LOCAL_DB_PATH):
            data = build_sample_dataset()
            with open(LOCAL_DB_PATH, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
            return data
        with open(LOCAL_DB_PATH, "r", encoding="utf-8") as f:
            return json.load(f)


def _save_local_db(data: dict) -> None:
    with LOCAL_DB_LOCK:
        with open(LOCAL_DB_PATH, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)


def reset_sample_data() -> None:
    data = build_sample_dataset()
    if is_local_mode():
        _save_local_db(data)
    else:
        for u in data["users"].values():
            get_table("users").put_item(Item=u)
        for inv in data["inventory"].values():
            get_table("inventory").put_item(Item=inv)
        for req in data["requests"].values():
            get_table("requests").put_item(Item=req)
        for sch in data["schedules"].values():
            get_table("schedules").put_item(Item=sch)


# ---------------------------------------------------------------------------
# Unified Data Access Layer (DynamoDB via Boto3 or Local Persistent JSON)
# ---------------------------------------------------------------------------
def get_table(key: str):
    return dynamodb.Table(TABLE_NAMES[key])


def _scan_all(table) -> list:
    """Scan all pages of a DynamoDB table using LastEvaluatedKey."""
    items = []
    resp = table.scan()
    items.extend(resp.get("Items", []))
    while "LastEvaluatedKey" in resp:
        resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
        items.extend(resp.get("Items", []))
    return normalize_decimals(items)


def db_get_user(email: str):
    email = email.strip().lower()
    if is_local_mode():
        return copy.deepcopy(_load_local_db()["users"].get(email))
    resp = get_table("users").get_item(Key={"email": email})
    item = resp.get("Item")
    return normalize_decimals(item) if item else None


def db_put_user(user_item: dict):
    if is_local_mode():
        db = _load_local_db()
        db["users"][user_item["email"]] = user_item
        _save_local_db(db)
        return
    get_table("users").put_item(Item=user_item)


def db_delete_user(email: str):
    email = email.strip().lower()
    if is_local_mode():
        db = _load_local_db()
        db["users"].pop(email, None)
        _save_local_db(db)
        return
    get_table("users").delete_item(Key={"email": email})


def db_scan_users():
    if is_local_mode():
        users = list(_load_local_db()["users"].values())
    else:
        users = _scan_all(get_table("users"))
    users.sort(key=lambda u: u.get("full_name", "").lower())
    return users


def db_get_inventory_all():
    if is_local_mode():
        items = list(_load_local_db()["inventory"].values())
    else:
        items = _scan_all(get_table("inventory"))

    order = {bg: idx for idx, bg in enumerate(BLOOD_GROUPS)}
    items.sort(key=lambda x: order.get(x.get("blood_group", ""), 99))
    return items


def db_get_inventory_item(blood_group: str):
    if is_local_mode():
        return copy.deepcopy(_load_local_db()["inventory"].get(blood_group))
    resp = get_table("inventory").get_item(Key={"blood_group": blood_group})
    item = resp.get("Item")
    return normalize_decimals(item) if item else None


def db_put_inventory_item(item: dict):
    if is_local_mode():
        db = _load_local_db()
        db["inventory"][item["blood_group"]] = item
        _save_local_db(db)
        return
    get_table("inventory").put_item(Item=item)


def db_seed_inventory(updated_by: str) -> int:
    existing = {item["blood_group"] for item in db_get_inventory_all()}
    created_count = 0
    for bg in BLOOD_GROUPS:
        if bg not in existing:
            db_put_inventory_item(
                {
                    "blood_group": bg,
                    "units_available": 10,
                    "min_threshold": 5,
                    "last_updated": utc_now_iso(),
                    "updated_by": updated_by,
                }
            )
            created_count += 1
    return created_count


def db_get_requests_all():
    if is_local_mode():
        items = list(_load_local_db()["requests"].values())
    else:
        items = _scan_all(get_table("requests"))
    items.sort(key=lambda x: x.get("created_at", ""), reverse=True)
    return items


def db_get_request(request_id: str):
    if is_local_mode():
        return copy.deepcopy(_load_local_db()["requests"].get(request_id))
    resp = get_table("requests").get_item(Key={"request_id": request_id})
    item = resp.get("Item")
    return normalize_decimals(item) if item else None


def db_put_request(item: dict):
    if is_local_mode():
        db = _load_local_db()
        db["requests"][item["request_id"]] = item
        _save_local_db(db)
        return
    get_table("requests").put_item(Item=item)


def db_delete_request(request_id: str):
    if is_local_mode():
        db = _load_local_db()
        db["requests"].pop(request_id, None)
        _save_local_db(db)
        return
    get_table("requests").delete_item(Key={"request_id": request_id})


def db_get_schedules_all():
    if is_local_mode():
        items = list(_load_local_db()["schedules"].values())
    else:
        items = _scan_all(get_table("schedules"))
    items.sort(key=lambda x: (x.get("donation_date", ""), x.get("created_at", "")), reverse=True)
    return items


def db_get_schedule(schedule_id: str):
    if is_local_mode():
        return copy.deepcopy(_load_local_db()["schedules"].get(schedule_id))
    resp = get_table("schedules").get_item(Key={"schedule_id": schedule_id})
    item = resp.get("Item")
    return normalize_decimals(item) if item else None


def db_put_schedule(item: dict):
    if is_local_mode():
        db = _load_local_db()
        db["schedules"][item["schedule_id"]] = item
        _save_local_db(db)
        return
    get_table("schedules").put_item(Item=item)


def db_delete_schedule(schedule_id: str):
    if is_local_mode():
        db = _load_local_db()
        db["schedules"].pop(schedule_id, None)
        _save_local_db(db)
        return
    get_table("schedules").delete_item(Key={"schedule_id": schedule_id})


# ---------------------------------------------------------------------------
# Automatic Blood Compatibility & Donor Matching Engine
# ---------------------------------------------------------------------------
def days_since_donation(last_date_str: str):
    if not last_date_str:
        return None
    try:
        dt = datetime.strptime(last_date_str, "%Y-%m-%d").date()
        return (datetime.now(timezone.utc).date() - dt).days
    except ValueError:
        return None


def is_donor_eligible(donor: dict) -> tuple[bool, str]:
    days = days_since_donation(donor.get("last_donation_date", ""))
    if days is None:
        return True, "Eligible (ready to donate)"
    if days >= WHOLE_BLOOD_COOLDOWN_DAYS:
        return True, f"Eligible ({days}d since last donation)"
    remaining = WHOLE_BLOOD_COOLDOWN_DAYS - days
    return False, f"Cooldown ({remaining}d remaining)"


def find_matching_donors(target_blood_group: str, target_city: str = "", include_unavailable: bool = False):
    """
    Match donors against a recipient blood group using real ABO/Rh compatibility rules
    and score them by exact match, city proximity, availability, and donation cooldown.
    """
    compatible_groups = COMPATIBLE_DONOR_GROUPS.get(target_blood_group, [target_blood_group])
    all_users = db_scan_users()
    matches = []

    norm_city = target_city.strip().lower()

    for user in all_users:
        if user.get("role") != "donor":
            continue
        donor_bg = user.get("blood_group", "")
        if donor_bg not in compatible_groups:
            continue
        available = bool(user.get("is_available", False))
        if not include_unavailable and not available:
            continue

        eligible, eligibility_label = is_donor_eligible(user)
        if not eligible:
            continue
        exact_match = donor_bg == target_blood_group
        same_city = bool(norm_city and user.get("city", "").strip().lower() == norm_city)

        score = 0
        score += 40 if exact_match else 20
        score += 30 if same_city else 0
        score += 20 if available else 0
        score += 10 if eligible else 0

        matches.append(
            {
                "donor": user,
                "score": score,
                "match_type": "Exact Match" if exact_match else "Compatible",
                "same_city": same_city,
                "available": available,
                "eligible": eligible,
                "eligibility_label": eligibility_label,
            }
        )

    matches.sort(
        key=lambda m: (
            m["score"],
            int(m["donor"].get("donation_count", 0)),
        ),
        reverse=True,
    )
    return matches


# ---------------------------------------------------------------------------
# Amazon SNS Notification Helpers
# ---------------------------------------------------------------------------
def publish_sns_notification(subject: str, message: str) -> tuple[bool, str]:
    clean_subject = " ".join((subject or "BloodBridge Alert").split())[:100]
    if is_local_mode():
        logger.info("[LOCAL SNS LOG] Subject: %s | Message: %s", clean_subject, message)
        return True, "Alert logged locally (ready for Amazon SNS when AWS is configured)."

    if not SNS_TOPIC_ARN:
        return False, "SNS_TOPIC_ARN is not configured; notification skipped."

    try:
        resp = sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=clean_subject,
            Message=message,
        )
        msg_id = resp.get("MessageId", "unknown")
        return True, f"Amazon SNS alert sent (MessageId: {msg_id})."
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.warning("SNS publish failed: %s", exc)
        return False, f"SNS alert could not be sent: {exc}"


def format_request_ticket_email(req_item: dict, event_label: str, match_count: int | None = None) -> tuple[str, str]:
    """Build a structured BloodBridge blood request ticket subject and email body."""
    req_id = req_item.get("request_id", "unknown")
    bg = req_item.get("blood_group", "")
    urgency = req_item.get("urgency", "Normal")
    city = req_item.get("city", "")
    subject = f"[BloodBridge Ticket {req_id}] {urgency.upper()}: {bg} at {req_item.get('hospital_name', '')} ({city})"
    lines = [
        f"BLOODBRIDGE APPLICATION TICKET — {event_label.upper()}",
        "=" * 54,
        f"Ticket / Request ID : {req_id}",
        f"Current Status      : {req_item.get('status', 'Pending')}",
        f"Urgency             : {urgency}",
        f"Patient / Ward      : {req_item.get('patient_name') or req_item.get('recipient_name', '')}",
        f"Blood Group Needed  : {bg}",
        f"Units Needed        : {req_item.get('units_needed', 1)}",
        f"Hospital            : {req_item.get('hospital_name', '')}, {city}",
        f"Contact Phone       : {req_item.get('contact_phone', '')}",
        f"Needed By           : {req_item.get('needed_by', 'Immediate')}",
        f"Requested By        : {req_item.get('recipient_name', '')} ({req_item.get('recipient_email', '')})",
        f"Matched Donor       : {req_item.get('matched_donor_name') or 'Pending Match'}"
        + (f" ({req_item.get('matched_donor_email')})" if req_item.get("matched_donor_email") else ""),
    ]
    if match_count is not None:
        lines.append(f"Compatible Donors   : {match_count} available")
    lines.extend(
        [
            f"Notes               : {req_item.get('notes') or 'None'}",
            f"Updated At          : {req_item.get('updated_at') or utc_now_iso()}",
            "=" * 54,
            "Manage or track this ticket in BloodBridge.",
        ]
    )
    return subject[:100], "\n".join(lines)


def subscribe_email_to_sns(email: str) -> tuple[bool, str]:
    if is_local_mode():
        logger.info("[LOCAL SNS LOG] Email subscribed: %s", email)
        return True, f"Notification preference saved for {email}."

    if not SNS_TOPIC_ARN:
        return False, "SNS_TOPIC_ARN is not configured."

    email = email.strip().lower()
    # Check existing subscription state if permitted by IAM
    try:
        paginator = sns_client.get_paginator("list_subscriptions_by_topic")
        for page in paginator.paginate(TopicArn=SNS_TOPIC_ARN):
            for sub in page.get("Subscriptions", []):
                if sub.get("Endpoint", "").strip().lower() == email:
                    arn = sub.get("SubscriptionArn", "")
                    if arn and arn != "PendingConfirmation":
                        return (
                            True,
                            f"{email} is already confirmed on Amazon SNS and will receive all BloodBridge ticket emails.",
                        )
                    if arn == "PendingConfirmation":
                        sns_client.subscribe(
                            TopicArn=SNS_TOPIC_ARN,
                            Protocol="email",
                            Endpoint=email,
                        )
                        return (
                            True,
                            f"Subscription for {email} is still Pending Confirmation. Please click 'Confirm subscription' in the AWS email (check Spam/Promotions) to start receiving ticket emails.",
                        )
    except (ClientError, BotoCoreError):
        pass

    try:
        sns_client.subscribe(
            TopicArn=SNS_TOPIC_ARN,
            Protocol="email",
            Endpoint=email,
        )
        return (
            True,
            f"One-time SNS confirmation email sent to {email}. Open it (check Spam) and click 'Confirm subscription' once to receive all BloodBridge ticket emails.",
        )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.warning("SNS subscribe failed: %s", exc)
        return False, f"SNS subscription failed: {exc}"


def get_aws_cloud_status() -> dict:
    status = {
        "storage_mode": STORAGE_MODE,
        "region": AWS_REGION,
        "sns_configured": bool(SNS_TOPIC_ARN),
        "sns_topic_arn": SNS_TOPIC_ARN or "Not configured",
        "iam_identity": f"Local Persistent JSON ({os.path.basename(LOCAL_DB_PATH)})" if is_local_mode() else "Checking...",
        "tables": TABLE_NAMES,
    }
    if is_local_mode():
        return status

    try:
        identity = sts_client.get_caller_identity()
        status["iam_identity"] = identity.get("Arn", "Authenticated")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        status["iam_identity"] = f"Unavailable ({exc})"
    return status


# ---------------------------------------------------------------------------
# Authentication & Role-Based Access Decorators
# ---------------------------------------------------------------------------
def login_required(view_func):
    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if "user" not in session:
            flash("Please sign in to access BloodBridge.", "warning")
            return redirect(url_for("login"))
        return view_func(*args, **kwargs)

    return wrapped


def roles_required(*allowed_roles):
    def decorator(view_func):
        @wraps(view_func)
        def wrapped(*args, **kwargs):
            user = session.get("user")
            if not user:
                flash("Please sign in to continue.", "warning")
                return redirect(url_for("login"))
            if user.get("role") not in allowed_roles:
                flash("You do not have permission to perform that action.", "danger")
                return redirect(url_for("dashboard"))
            return view_func(*args, **kwargs)

        return wrapped

    return decorator


def refresh_session_user(email: str):
    fresh = db_get_user(email)
    if fresh:
        session["user"] = {
            "user_id": fresh.get("user_id"),
            "email": fresh["email"],
            "full_name": fresh["full_name"],
            "role": fresh["role"],
            "blood_group": fresh["blood_group"],
            "phone": fresh.get("phone", ""),
            "city": fresh.get("city", ""),
            "age": fresh.get("age", 25),
            "is_available": bool(fresh.get("is_available", False)),
            "last_donation_date": fresh.get("last_donation_date", ""),
            "donation_count": int(fresh.get("donation_count", 0)),
        }


@app.context_processor
def inject_globals():
    return {
        "current_user": session.get("user"),
        "local_mode": is_local_mode(),
        "storage_mode": STORAGE_MODE,
        "blood_groups": BLOOD_GROUPS,
        "compatible_donor_groups": COMPATIBLE_DONOR_GROUPS,
        "compatible_recipient_groups": COMPATIBLE_RECIPIENT_GROUPS,
        "time_slots": TIME_SLOTS,
        "donation_centers": DONATION_CENTERS,
        "donation_types": DONATION_TYPES,
        "today_date": today_str(),
    }


def format_aws_error(exc: Exception) -> str:
    return (
        f"AWS connection error: {exc}. Verify your DynamoDB tables exist in "
        f"region '{AWS_REGION}' and your EC2 IAM role / AWS credentials are attached."
    )


# ---------------------------------------------------------------------------
# Public & Authentication Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    inventory = []
    requests_list = []
    donors = []
    try:
        inventory = db_get_inventory_all()
        requests_list = db_get_requests_all()
        donors = [u for u in db_scan_users() if u.get("role") == "donor"]
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "warning")

    total_units = sum(int(item.get("units_available", 0)) for item in inventory)
    available_donors = sum(1 for d in donors if d.get("is_available"))
    open_requests = [r for r in requests_list if r.get("status") in ("Pending", "Matched", "Approved")]
    emergency_count = sum(1 for r in open_requests if r.get("urgency") == "Emergency")

    return render_template(
        "index.html",
        inventory=inventory,
        total_units=total_units,
        available_donors=available_donors,
        total_donors=len(donors),
        open_requests=open_requests[:4],
        emergency_count=emergency_count,
    )


@app.route("/health")
def health():
    return jsonify(
        {
            "status": "ok",
            "service": "BloodBridge",
            "storage_mode": STORAGE_MODE,
            "region": AWS_REGION,
            "timestamp": utc_now_iso(),
        }
    )


@app.route("/register", methods=["GET", "POST"])
def register():
    if "user" in session:
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        role = request.form.get("role", "donor").strip().lower()
        blood_group = request.form.get("blood_group", "O+").strip()
        phone = request.form.get("phone", "").strip()
        city = request.form.get("city", "").strip()
        last_donation_date = request.form.get("last_donation_date", "").strip()
        is_available = request.form.get("is_available") == "on"

        try:
            age = int(request.form.get("age", 25))
        except ValueError:
            age = 25

        if not full_name or not email or not password or not phone or not city:
            flash("Please complete all required registration fields.", "danger")
            return render_template("register.html")

        if role not in ("donor", "recipient"):
            flash("Invalid account role selected.", "danger")
            return render_template("register.html")

        if role == "donor" and (age < 18 or age > 65):
            flash("Blood donors must be between 18 and 65 years old.", "danger")
            return render_template("register.html")

        if blood_group not in BLOOD_GROUPS:
            flash("Invalid blood group selected.", "danger")
            return render_template("register.html")

        try:
            if db_get_user(email):
                flash("An account with that email already exists. Please sign in.", "warning")
                return redirect(url_for("login"))

            user_item = {
                "user_id": f"usr-{uuid.uuid4().hex[:8]}",
                "email": email,
                "full_name": full_name,
                "password_hash": generate_password_hash(password),
                "role": role,
                "blood_group": blood_group,
                "phone": phone,
                "city": city,
                "age": age,
                "is_available": is_available if role == "donor" else False,
                "last_donation_date": last_donation_date if role == "donor" else "",
                "donation_count": 0,
                "created_at": utc_now_iso(),
            }
            db_put_user(user_item)
            flash("Account created successfully! Sign in to continue.", "success")
            return redirect(url_for("login"))
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            flash(format_aws_error(exc), "danger")

    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    if "user" in session:
        return redirect(url_for("dashboard"))

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")

        try:
            user = db_get_user(email)
            if not user or not check_password_hash(user.get("password_hash", ""), password):
                flash("Invalid email or password.", "danger")
                return render_template("login.html")

            refresh_session_user(user["email"])
            flash(f"Welcome back, {user['full_name']}!", "success")
            return redirect(url_for("dashboard"))
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            flash(format_aws_error(exc), "danger")

    return render_template("login.html")


@app.route("/logout")
def logout():
    session.clear()
    flash("You have been signed out.", "info")
    return redirect(url_for("index"))


@app.route("/profile", methods=["GET", "POST"])
@login_required
def profile():
    user_email = session["user"]["email"]
    user_record = db_get_user(user_email)
    if not user_record:
        session.clear()
        return redirect(url_for("login"))

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        blood_group = request.form.get("blood_group", user_record["blood_group"]).strip()
        phone = request.form.get("phone", "").strip()
        city = request.form.get("city", "").strip()
        last_donation_date = request.form.get("last_donation_date", "").strip()
        is_available = request.form.get("is_available") == "on"
        new_password = request.form.get("new_password", "").strip()

        try:
            age = int(request.form.get("age", user_record.get("age", 25)))
        except ValueError:
            age = int(user_record.get("age", 25))

        if not full_name or not phone or not city or blood_group not in BLOOD_GROUPS:
            flash("Please provide valid profile details.", "danger")
            return render_template("profile.html", user_record=user_record)

        user_record["full_name"] = full_name
        user_record["blood_group"] = blood_group
        user_record["phone"] = phone
        user_record["city"] = city
        user_record["age"] = age
        if user_record["role"] == "donor":
            user_record["is_available"] = is_available
            user_record["last_donation_date"] = last_donation_date
        if new_password:
            if len(new_password) < 6:
                flash("New password must be at least 6 characters.", "danger")
                return render_template("profile.html", user_record=user_record)
            user_record["password_hash"] = generate_password_hash(new_password)

        try:
            db_put_user(user_record)
            refresh_session_user(user_email)
            flash("Profile updated successfully.", "success")
            return redirect(url_for("profile"))
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            flash(format_aws_error(exc), "danger")

    return render_template("profile.html", user_record=user_record)


# ---------------------------------------------------------------------------
# Dashboard & Admin Command Center
# ---------------------------------------------------------------------------
@app.route("/dashboard")
@login_required
def dashboard():
    user = session["user"]
    inventory = []
    requests_list = []
    schedules_list = []
    donors_list = []
    match_summaries = []
    cloud_status = get_aws_cloud_status() if user["role"] == "admin" else None

    try:
        inventory = db_get_inventory_all()
        all_requests = db_get_requests_all()
        all_schedules = db_get_schedules_all()
        all_users = db_scan_users()
        donors_list = [u for u in all_users if u.get("role") == "donor"]

        if user["role"] == "admin":
            requests_list = all_requests[:8]
            schedules_list = all_schedules[:8]
            for req in all_requests:
                if req.get("status") in ("Pending", "Matched"):
                    matches = find_matching_donors(req["blood_group"], req.get("city", ""))
                    match_summaries.append(
                        {
                            "request": req,
                            "match_count": len(matches),
                            "top_match": matches[0] if matches else None,
                        }
                    )
            match_summaries = match_summaries[:5]
        elif user["role"] == "donor":
            requests_list = [
                r
                for r in all_requests
                if r.get("status") in ("Pending", "Matched", "Approved")
                and (
                    user["blood_group"] in COMPATIBLE_DONOR_GROUPS.get(r.get("blood_group", ""), [])
                    or r.get("urgency") == "Emergency"
                )
            ][:8]
            schedules_list = [s for s in all_schedules if s.get("donor_email") == user["email"]][:8]
        else:
            requests_list = [r for r in all_requests if r.get("recipient_email") == user["email"]][:8]
            schedules_list = []
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    total_units = sum(int(i.get("units_available", 0)) for i in inventory)
    max_units = max([int(i.get("units_available", 0)) for i in inventory] + [1])
    low_stock_groups = [
        i for i in inventory if int(i.get("units_available", 0)) <= int(i.get("min_threshold", 5))
    ]
    open_emergencies = sum(
        1
        for r in requests_list
        if r.get("urgency") == "Emergency" and r.get("status") in ("Pending", "Matched", "Approved")
    )
    available_donors_count = sum(1 for d in donors_list if d.get("is_available"))
    scheduled_count = sum(1 for s in schedules_list if s.get("status") in ("Scheduled", "Checked In"))

    return render_template(
        "dashboard.html",
        inventory=inventory,
        requests_list=requests_list,
        schedules_list=schedules_list,
        donors_count=available_donors_count,
        total_donors=len(donors_list),
        scheduled_count=scheduled_count,
        total_units=total_units,
        max_units=max_units,
        low_stock_groups=low_stock_groups,
        open_emergencies=open_emergencies,
        match_summaries=match_summaries,
        cloud_status=cloud_status,
    )


@app.route("/donor/availability", methods=["POST"])
@roles_required("donor")
def toggle_availability():
    email = session["user"]["email"]
    try:
        user_record = db_get_user(email)
        if user_record:
            new_state = not bool(user_record.get("is_available", False))
            user_record["is_available"] = new_state
            db_put_user(user_record)
            refresh_session_user(email)
            flash(
                f"Donor status updated to: {'Available for Donations' if new_state else 'Unavailable'}.",
                "success",
            )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")
    return redirect(request.referrer or url_for("dashboard"))


@app.route("/admin/reset-sample-data", methods=["POST"])
@roles_required("admin")
def admin_reset_sample_data():
    try:
        reset_sample_data()
        refresh_session_user(session["user"]["email"])
        flash("Sample donors, inventory, requests, and schedules restored.", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")
    return redirect(url_for("dashboard"))


# ---------------------------------------------------------------------------
# Donor Directory, Search & Full CRUD
# ---------------------------------------------------------------------------
@app.route("/donors")
@login_required
def donors_page():
    q = request.args.get("q", "").strip().lower()
    blood_group = request.args.get("blood_group", "").strip()
    match_mode = request.args.get("match_mode", "compatible").strip()
    city_filter = request.args.get("city", "").strip().lower()
    availability_filter = request.args.get("availability", "").strip()

    donors = []
    open_requests = []
    try:
        all_users = db_scan_users()
        all_donors = [u for u in all_users if u.get("role") == "donor"]
        open_requests = [
            r for r in db_get_requests_all() if r.get("status") in ("Pending", "Matched", "Approved")
        ]

        allowed_groups = None
        if blood_group in BLOOD_GROUPS:
            if match_mode == "exact":
                allowed_groups = {blood_group}
            else:
                allowed_groups = set(COMPATIBLE_DONOR_GROUPS.get(blood_group, [blood_group]))

        for d in all_donors:
            if allowed_groups and d.get("blood_group") not in allowed_groups:
                continue
            if city_filter and city_filter not in d.get("city", "").lower():
                continue
            if availability_filter == "available" and not d.get("is_available"):
                continue
            if availability_filter == "unavailable" and d.get("is_available"):
                continue
            if q:
                haystack = " ".join(
                    [
                        d.get("full_name", ""),
                        d.get("email", ""),
                        d.get("phone", ""),
                        d.get("city", ""),
                        d.get("blood_group", ""),
                    ]
                ).lower()
                if q not in haystack:
                    continue

            eligible, eligibility_label = is_donor_eligible(d)
            d_copy = dict(d)
            d_copy["eligible"] = eligible
            d_copy["eligibility_label"] = eligibility_label
            d_copy["match_kind"] = (
                "Exact Match"
                if (blood_group and d.get("blood_group") == blood_group)
                else ("Compatible" if blood_group else "")
            )
            donors.append(d_copy)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return render_template(
        "donors.html",
        donors=donors,
        open_requests=open_requests,
        filters={
            "q": request.args.get("q", ""),
            "blood_group": blood_group,
            "match_mode": match_mode,
            "city": request.args.get("city", ""),
            "availability": availability_filter,
        },
    )


@app.route("/donors/add", methods=["POST"])
@roles_required("admin")
def add_donor():
    full_name = request.form.get("full_name", "").strip()
    email = request.form.get("email", "").strip().lower()
    password = request.form.get("password", "").strip() or "Donor@123"
    blood_group = request.form.get("blood_group", "O+").strip()
    phone = request.form.get("phone", "").strip()
    city = request.form.get("city", "").strip()
    last_donation_date = request.form.get("last_donation_date", "").strip()
    is_available = request.form.get("is_available") == "on"

    try:
        age = int(request.form.get("age", 25))
    except ValueError:
        age = 25

    if not full_name or not email or not phone or not city or blood_group not in BLOOD_GROUPS:
        flash("Please provide all required donor details.", "danger")
        return redirect(url_for("donors_page"))

    if age < 18 or age > 65:
        flash("Donor age must be between 18 and 65.", "danger")
        return redirect(url_for("donors_page"))

    try:
        if db_get_user(email):
            flash(f"A user with email {email} already exists.", "warning")
            return redirect(url_for("donors_page"))

        db_put_user(
            {
                "user_id": f"usr-{uuid.uuid4().hex[:8]}",
                "email": email,
                "full_name": full_name,
                "password_hash": generate_password_hash(password),
                "role": "donor",
                "blood_group": blood_group,
                "phone": phone,
                "city": city,
                "age": age,
                "is_available": is_available,
                "last_donation_date": last_donation_date,
                "donation_count": 0,
                "created_at": utc_now_iso(),
            }
        )
        flash(f"Donor {full_name} ({blood_group}) added.", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("donors_page"))


@app.route("/donors/<path:email>/edit", methods=["POST"])
@roles_required("admin")
def edit_donor(email: str):
    email = email.strip().lower()
    try:
        donor = db_get_user(email)
        if not donor or donor.get("role") != "donor":
            flash("Donor record not found.", "warning")
            return redirect(url_for("donors_page"))

        full_name = request.form.get("full_name", "").strip()
        blood_group = request.form.get("blood_group", donor["blood_group"]).strip()
        phone = request.form.get("phone", "").strip()
        city = request.form.get("city", "").strip()
        last_donation_date = request.form.get("last_donation_date", "").strip()
        is_available = request.form.get("is_available") == "on"

        try:
            age = int(request.form.get("age", donor.get("age", 25)))
            donation_count = max(0, int(request.form.get("donation_count", donor.get("donation_count", 0))))
        except ValueError:
            flash("Age and donation count must be valid numbers.", "danger")
            return redirect(url_for("donors_page"))

        if not full_name or not phone or not city or blood_group not in BLOOD_GROUPS:
            flash("Please complete all required donor fields.", "danger")
            return redirect(url_for("donors_page"))

        donor["full_name"] = full_name
        donor["blood_group"] = blood_group
        donor["phone"] = phone
        donor["city"] = city
        donor["age"] = age
        donor["is_available"] = is_available
        donor["last_donation_date"] = last_donation_date
        donor["donation_count"] = donation_count
        db_put_user(donor)
        flash(f"Updated donor {full_name}.", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("donors_page"))


@app.route("/donors/<path:email>/delete", methods=["POST"])
@roles_required("admin")
def delete_donor(email: str):
    email = email.strip().lower()
    if email == session["user"]["email"]:
        flash("You cannot delete your own active session account.", "danger")
        return redirect(url_for("donors_page"))
    try:
        donor = db_get_user(email)
        if not donor:
            flash("Donor record not found.", "warning")
        else:
            db_delete_user(email)
            flash(f"Deleted donor {donor.get('full_name', email)}.", "info")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")
    return redirect(url_for("donors_page"))


# ---------------------------------------------------------------------------
# Blood Bank Inventory Routes
# ---------------------------------------------------------------------------
@app.route("/inventory")
@login_required
def inventory():
    items = []
    try:
        items = db_get_inventory_all()
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")
    return render_template("inventory.html", inventory=items)


@app.route("/inventory/seed", methods=["POST"])
@roles_required("admin")
def seed_inventory():
    try:
        created = db_seed_inventory(session["user"]["email"])
        if created:
            flash(f"Seeded {created} blood group records.", "success")
        else:
            flash("All 8 blood groups are already present in inventory.", "info")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")
    return redirect(url_for("inventory"))


@app.route("/inventory/update", methods=["POST"])
@roles_required("admin")
def update_inventory():
    blood_group = request.form.get("blood_group", "").strip()
    try:
        units = max(0, int(request.form.get("units_available", 0)))
        threshold = max(1, int(request.form.get("min_threshold", 5)))
    except ValueError:
        flash("Units and threshold must be valid numbers.", "danger")
        return redirect(url_for("inventory"))

    if blood_group not in BLOOD_GROUPS:
        flash("Invalid blood group selected.", "danger")
        return redirect(url_for("inventory"))

    try:
        db_put_inventory_item(
            {
                "blood_group": blood_group,
                "units_available": units,
                "min_threshold": threshold,
                "last_updated": utc_now_iso(),
                "updated_by": session["user"]["email"],
            }
        )
        flash(f"Updated {blood_group} inventory to {units} units.", "success")

        if units <= threshold:
            ok, sns_msg = publish_sns_notification(
                subject=f"[BloodBridge Alert] Low Stock for {blood_group}",
                message=(
                    f"LOW INVENTORY ALERT\n"
                    f"Blood Group: {blood_group}\n"
                    f"Units Remaining: {units}\n"
                    f"Minimum Threshold: {threshold}\n"
                    f"Updated By: {session['user']['email']}"
                ),
            )
            flash(sns_msg, "warning" if ok else "info")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("inventory"))


@app.route("/inventory/adjust", methods=["POST"])
@roles_required("admin")
def adjust_inventory():
    blood_group = request.form.get("blood_group", "").strip()
    try:
        delta = int(request.form.get("delta", 0))
    except ValueError:
        flash("Invalid adjustment value.", "danger")
        return redirect(url_for("inventory"))

    if blood_group not in BLOOD_GROUPS or delta == 0:
        flash("Invalid blood group or adjustment.", "danger")
        return redirect(url_for("inventory"))

    try:
        item = db_get_inventory_item(blood_group)
        if not item:
            item = {"blood_group": blood_group, "units_available": 0, "min_threshold": 5}
        new_units = max(0, int(item.get("units_available", 0)) + delta)
        threshold = int(item.get("min_threshold", 5))
        db_put_inventory_item(
            {
                "blood_group": blood_group,
                "units_available": new_units,
                "min_threshold": threshold,
                "last_updated": utc_now_iso(),
                "updated_by": session["user"]["email"],
            }
        )
        flash(f"{blood_group} adjusted to {new_units} units.", "success")
        if new_units <= threshold and delta < 0:
            publish_sns_notification(
                subject=f"[BloodBridge Alert] Low Stock for {blood_group}",
                message=f"{blood_group} inventory dropped to {new_units} units (threshold {threshold}).",
            )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("inventory"))


# ---------------------------------------------------------------------------
# Blood Request Routes, Automatic Matching & Tracking
# ---------------------------------------------------------------------------
@app.route("/requests")
@login_required
def requests_page():
    user = session["user"]
    items = []
    enriched = []
    try:
        all_items = db_get_requests_all()
        if user["role"] == "admin":
            items = all_items
        elif user["role"] == "recipient":
            items = [r for r in all_items if r.get("recipient_email") == user["email"]]
        else:
            items = [
                r
                for r in all_items
                if r.get("status") in ("Pending", "Matched", "Approved")
                or r.get("matched_donor_email") == user["email"]
            ]

        inventory_map = {i["blood_group"]: int(i.get("units_available", 0)) for i in db_get_inventory_all()}
        for r in items:
            matches = find_matching_donors(r["blood_group"], r.get("city", ""))
            r_copy = dict(r)
            r_copy["auto_match_count"] = len(matches)
            r_copy["inventory_units"] = inventory_map.get(r["blood_group"], 0)
            enriched.append(r_copy)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return render_template("requests.html", requests_list=enriched)


@app.route("/requests/create", methods=["POST"])
@roles_required("recipient", "admin")
def create_blood_request():
    user = session["user"]
    blood_group = request.form.get("blood_group", "").strip()
    urgency = request.form.get("urgency", "Normal").strip()
    hospital_name = request.form.get("hospital_name", "").strip()
    patient_name = request.form.get("patient_name", "").strip() or "Hospital Patient"
    city = request.form.get("city", user.get("city", "")).strip()
    contact_phone = request.form.get("contact_phone", user.get("phone", "")).strip()
    needed_by = request.form.get("needed_by", "").strip() or today_str()
    notes = request.form.get("notes", "").strip()

    try:
        units_needed = max(1, int(request.form.get("units_needed", 1)))
    except ValueError:
        flash("Units needed must be a positive integer.", "danger")
        return redirect(url_for("requests_page"))

    if blood_group not in BLOOD_GROUPS or not hospital_name or not city or not contact_phone:
        flash("Please fill in all required blood request details.", "danger")
        return redirect(url_for("requests_page"))

    if urgency not in ("Normal", "Urgent", "Emergency"):
        urgency = "Normal"

    req_id = f"req-{uuid.uuid4().hex[:8]}"
    now = utc_now_iso()

    try:
        matches = find_matching_donors(blood_group, city)
        timeline = [
            {
                "status": "Pending",
                "timestamp": now,
                "actor": user["email"],
                "note": f"Request submitted ({urgency}) — {len(matches)} compatible donor(s) detected automatically.",
            }
        ]

        item = {
            "request_id": req_id,
            "recipient_email": user["email"],
            "recipient_name": user["full_name"],
            "patient_name": patient_name,
            "blood_group": blood_group,
            "units_needed": units_needed,
            "urgency": urgency,
            "hospital_name": hospital_name,
            "city": city,
            "contact_phone": contact_phone,
            "needed_by": needed_by,
            "status": "Pending",
            "matched_donor_email": "",
            "matched_donor_name": "",
            "notes": notes,
            "timeline": timeline,
            "created_at": now,
            "updated_at": now,
        }
        db_put_request(item)
        flash(
            f"Blood request {req_id} created! Automatic matching found {len(matches)} compatible available donor(s).",
            "success",
        )

        subj, body = format_request_ticket_email(item, f"New {urgency} Request Created", match_count=len(matches))
        ok, sns_msg = publish_sns_notification(subject=subj, message=body)
        flash(sns_msg, "info" if ok else "warning")

        return redirect(url_for("request_detail", request_id=req_id))
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("requests_page"))


@app.route("/track")
@login_required
def track_lookup():
    req_id = request.args.get("request_id", "").strip()
    if not req_id:
        return redirect(url_for("requests_page"))
    req_item = db_get_request(req_id)
    if not req_item:
        flash(f"No blood request found with ID '{req_id}'.", "warning")
        return redirect(url_for("requests_page"))
    return redirect(url_for("request_detail", request_id=req_id))


@app.route("/requests/<request_id>")
@login_required
def request_detail(request_id: str):
    user = session["user"]
    try:
        req_item = db_get_request(request_id)
        if not req_item:
            flash("Blood request not found.", "warning")
            return redirect(url_for("requests_page"))

        # Check visibility: admins see all; recipients see own; donors see open requests
        if user["role"] == "recipient" and req_item.get("recipient_email") != user["email"]:
            flash("You can only track your own blood requests.", "danger")
            return redirect(url_for("requests_page"))

        matches = find_matching_donors(
            req_item["blood_group"],
            req_item.get("city", ""),
            include_unavailable=True,
        )
        inv = db_get_inventory_item(req_item["blood_group"])
        inv_units = int(inv.get("units_available", 0)) if inv else 0
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")
        return redirect(url_for("requests_page"))

    return render_template(
        "request_detail.html",
        req_item=req_item,
        matches=matches,
        inv_units=inv_units,
    )


@app.route("/requests/<request_id>/edit", methods=["POST"])
@login_required
def edit_blood_request(request_id: str):
    user = session["user"]
    try:
        req_item = db_get_request(request_id)
        if not req_item:
            flash("Blood request not found.", "warning")
            return redirect(url_for("requests_page"))

        is_owner = req_item.get("recipient_email") == user["email"]
        if user["role"] != "admin" and not (is_owner and req_item.get("status") in ("Pending", "Matched")):
            flash("You cannot edit this blood request.", "danger")
            return redirect(url_for("request_detail", request_id=request_id))

        blood_group = request.form.get("blood_group", req_item["blood_group"]).strip()
        urgency = request.form.get("urgency", req_item["urgency"]).strip()
        hospital_name = request.form.get("hospital_name", "").strip()
        patient_name = request.form.get("patient_name", "").strip() or "Hospital Patient"
        city = request.form.get("city", "").strip()
        contact_phone = request.form.get("contact_phone", "").strip()
        needed_by = request.form.get("needed_by", "").strip() or req_item.get("needed_by", today_str())
        notes = request.form.get("notes", "").strip()

        try:
            units_needed = max(1, int(request.form.get("units_needed", req_item["units_needed"])))
        except ValueError:
            flash("Units needed must be a valid positive number.", "danger")
            return redirect(url_for("request_detail", request_id=request_id))

        if blood_group not in BLOOD_GROUPS or not hospital_name or not city or not contact_phone:
            flash("Please provide all required fields.", "danger")
            return redirect(url_for("request_detail", request_id=request_id))

        now = utc_now_iso()
        req_item["blood_group"] = blood_group
        req_item["units_needed"] = units_needed
        req_item["urgency"] = urgency if urgency in ("Normal", "Urgent", "Emergency") else "Normal"
        req_item["hospital_name"] = hospital_name
        req_item["patient_name"] = patient_name
        req_item["city"] = city
        req_item["contact_phone"] = contact_phone
        req_item["needed_by"] = needed_by
        req_item["notes"] = notes
        req_item["updated_at"] = now
        req_item.setdefault("timeline", []).append(
            {
                "status": req_item["status"],
                "timestamp": now,
                "actor": user["email"],
                "note": f"Request details updated ({blood_group}, {units_needed} unit(s), {req_item['urgency']}).",
            }
        )
        db_put_request(req_item)
        flash(f"Updated blood request {request_id}.", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("request_detail", request_id=request_id))


@app.route("/requests/<request_id>/delete", methods=["POST"])
@login_required
def delete_blood_request(request_id: str):
    user = session["user"]
    try:
        req_item = db_get_request(request_id)
        if not req_item:
            flash("Blood request not found.", "warning")
            return redirect(url_for("requests_page"))

        is_owner = req_item.get("recipient_email") == user["email"]
        if user["role"] != "admin" and not is_owner:
            flash("You do not have permission to delete this request.", "danger")
            return redirect(url_for("requests_page"))

        db_delete_request(request_id)
        flash(f"Deleted blood request {request_id}.", "info")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")
    return redirect(url_for("requests_page"))


@app.route("/requests/<request_id>/match", methods=["POST"])
@login_required
def auto_match_request(request_id: str):
    user = session["user"]
    try:
        req_item = db_get_request(request_id)
        if not req_item:
            flash("Blood request not found.", "warning")
            return redirect(url_for("requests_page"))

        is_owner = req_item.get("recipient_email") == user["email"]
        if user["role"] != "admin" and not (user["role"] == "recipient" and is_owner):
            flash("Only the request owner or an administrator can trigger auto-matching.", "danger")
            return redirect(url_for("request_detail", request_id=request_id))

        matches = find_matching_donors(req_item["blood_group"], req_item.get("city", ""))
        if not matches:
            flash("No currently available compatible donors found. Try broadening city or alerting all donors.", "warning")
            return redirect(url_for("request_detail", request_id=request_id))

        best = matches[0]["donor"]
        now = utc_now_iso()
        req_item["matched_donor_email"] = best["email"]
        req_item["matched_donor_name"] = best["full_name"]
        if req_item["status"] == "Pending":
            req_item["status"] = "Matched"
        req_item["updated_at"] = now
        req_item.setdefault("timeline", []).append(
            {
                "status": req_item["status"],
                "timestamp": now,
                "actor": user["email"],
                "note": f"Auto-matched with top donor {best['full_name']} ({best['blood_group']}, {best['city']}, score {matches[0]['score']}/100).",
            }
        )
        db_put_request(req_item)
        subj, body = format_request_ticket_email(req_item, "Donor Auto-Matched")
        publish_sns_notification(subject=subj, message=body)
        flash(
            f"Auto-matched {request_id} with {best['full_name']} ({best['blood_group']}, {best['city']}).",
            "success",
        )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("request_detail", request_id=request_id))


@app.route("/requests/<request_id>/assign-donor", methods=["POST"])
@roles_required("admin", "recipient", "donor")
def assign_donor_to_request(request_id: str):
    user = session["user"]
    donor_email = request.form.get("donor_email", "").strip().lower()
    if user["role"] == "donor" and not donor_email:
        donor_email = user["email"]

    try:
        req_item = db_get_request(request_id)
        donor = db_get_user(donor_email)
        if not req_item or not donor or donor.get("role") != "donor":
            flash("Request or donor not found.", "warning")
            return redirect(url_for("request_detail", request_id=request_id))

        is_request_owner = req_item.get("recipient_email") == user["email"]
        if user["role"] == "recipient" and not is_request_owner:
            flash("You can only assign a donor to your own blood request.", "danger")
            return redirect(url_for("request_detail", request_id=request_id))
        if user["role"] == "donor" and donor_email != user["email"]:
            flash("Donors can only assign themselves to a request.", "danger")
            return redirect(url_for("request_detail", request_id=request_id))

        eligible, eligibility_message = is_donor_eligible(donor)
        if not eligible:
            flash(f"Donor is not currently eligible: {eligibility_message}.", "danger")
            return redirect(url_for("request_detail", request_id=request_id))

        if donor["blood_group"] not in COMPATIBLE_DONOR_GROUPS.get(req_item["blood_group"], []):
            flash(
                f"Incompatible blood groups: donor {donor['blood_group']} cannot donate to {req_item['blood_group']}.",
                "danger",
            )
            return redirect(url_for("request_detail", request_id=request_id))

        now = utc_now_iso()
        req_item["matched_donor_email"] = donor["email"]
        req_item["matched_donor_name"] = donor["full_name"]
        if req_item["status"] == "Pending":
            req_item["status"] = "Matched"
        req_item["updated_at"] = now
        req_item.setdefault("timeline", []).append(
            {
                "status": req_item["status"],
                "timestamp": now,
                "actor": user["email"],
                "note": f"Assigned compatible donor {donor['full_name']} ({donor['blood_group']}).",
            }
        )
        db_put_request(req_item)
        subj, body = format_request_ticket_email(req_item, "Donor Assigned")
        publish_sns_notification(subject=subj, message=body)
        flash(f"Donor {donor['full_name']} assigned to request {request_id}.", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("request_detail", request_id=request_id))


@app.route("/requests/approved-fulfilled")
@login_required
def approved_fulfilled_page():
    user = session["user"]
    approved_list = []
    fulfilled_list = []
    try:
        all_items = db_get_requests_all()
        if user["role"] == "admin":
            visible = all_items
        elif user["role"] == "recipient":
            visible = [r for r in all_items if r.get("recipient_email") == user["email"]]
        else:
            visible = [
                r
                for r in all_items
                if r.get("matched_donor_email") == user["email"]
                or user["blood_group"] in COMPATIBLE_DONOR_GROUPS.get(r.get("blood_group", ""), [])
            ]

        approved_list = [r for r in visible if r.get("status") == "Approved"]
        fulfilled_list = [r for r in visible if r.get("status") == "Fulfilled"]
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    total_fulfilled_units = sum(int(r.get("units_needed", 0)) for r in fulfilled_list)
    return render_template(
        "approved_fulfilled.html",
        approved_list=approved_list,
        fulfilled_list=fulfilled_list,
        total_fulfilled_units=total_fulfilled_units,
    )


@app.route("/requests/<request_id>/status", methods=["POST"])
@login_required
def update_request_status(request_id: str):
    user = session["user"]
    new_status = request.form.get("status", "").strip()
    if new_status not in ("Pending", "Matched", "Approved", "Fulfilled", "Cancelled"):
        flash("Invalid request status.", "danger")
        return redirect(url_for("requests_page"))

    try:
        req_item = db_get_request(request_id)
        if not req_item:
            flash("Blood request not found.", "warning")
            return redirect(url_for("requests_page"))

        is_admin = user["role"] == "admin"
        is_owner = req_item.get("recipient_email") == user["email"]
        is_matched_donor = req_item.get("matched_donor_email") == user["email"]
        is_compatible_donor = (
            user["role"] == "donor"
            and user["blood_group"] in COMPATIBLE_DONOR_GROUPS.get(req_item.get("blood_group", ""), [])
        )

        # Permission rules:
        # - Admin: any transition
        # - Recipient (owner): Approve, Fulfill, or Cancel own request
        # - Matched donor (or compatible donor on Pending): Approve or Fulfill
        allowed = False
        if is_admin:
            allowed = True
        elif is_owner and new_status in ("Approved", "Fulfilled", "Cancelled"):
            allowed = True
        elif (is_matched_donor or (is_compatible_donor and req_item.get("status") == "Pending")) and new_status in (
            "Approved",
            "Fulfilled",
        ):
            allowed = True

        if not allowed:
            flash("You do not have permission to update this request status.", "danger")
            return redirect(request.referrer or url_for("requests_page"))

        # If a compatible donor approves/fulfills an unassigned request, assign them automatically
        if user["role"] == "donor" and not req_item.get("matched_donor_email"):
            req_item["matched_donor_email"] = user["email"]
            req_item["matched_donor_name"] = user["full_name"]

        fulfillment_note = f"Status updated to {new_status} by {user['full_name']} ({user['role']})."

        if new_status == "Fulfilled" and req_item.get("status") != "Fulfilled":
            bg = req_item["blood_group"]
            needed = int(req_item.get("units_needed", 1))
            inv = db_get_inventory_item(bg)
            available = int(inv.get("units_available", 0)) if inv else 0

            if available >= needed:
                remaining = available - needed
                threshold = int(inv.get("min_threshold", 5)) if inv else 5
                db_put_inventory_item(
                    {
                        "blood_group": bg,
                        "units_available": remaining,
                        "min_threshold": threshold,
                        "last_updated": utc_now_iso(),
                        "updated_by": user["email"],
                    }
                )
                fulfillment_note = f"Fulfilled ({needed} unit(s) {bg} dispatched from inventory; {remaining} remaining)."
                if remaining <= threshold:
                    publish_sns_notification(
                        subject=f"[BloodBridge Alert] Low Stock for {bg}",
                        message=f"{bg} inventory dropped to {remaining} units after fulfilling {request_id}.",
                    )
            elif is_matched_donor or req_item.get("matched_donor_email"):
                # Direct donor-to-recipient fulfillment when bank stock is lower than needed
                fulfillment_note = f"Fulfilled directly via matched donor {req_item.get('matched_donor_name') or user['full_name']}."
            else:
                flash(
                    f"Insufficient {bg} inventory ({available} available, {needed} needed). Match a donor or restock inventory first.",
                    "danger",
                )
                return redirect(request.referrer or url_for("request_detail", request_id=request_id))

            # Update matched donor donation stats if fulfilled with a matched donor
            donor_email = req_item.get("matched_donor_email")
            if donor_email:
                donor_rec = db_get_user(donor_email)
                if donor_rec:
                    donor_rec["last_donation_date"] = today_str()
                    donor_rec["donation_count"] = int(donor_rec.get("donation_count", 0)) + 1
                    db_put_user(donor_rec)
                    if donor_email == user["email"]:
                        refresh_session_user(user["email"])

        now = utc_now_iso()
        req_item["status"] = new_status
        req_item["updated_at"] = now
        req_item.setdefault("timeline", []).append(
            {
                "status": new_status,
                "timestamp": now,
                "actor": user["email"],
                "note": fulfillment_note,
            }
        )
        db_put_request(req_item)
        subj, body = format_request_ticket_email(req_item, f"Status Updated to {new_status}")
        ok, sns_msg = publish_sns_notification(subject=subj, message=body)
        flash(f"Request {request_id} marked as {new_status}. {sns_msg}", "success" if ok else "warning")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(request.referrer or url_for("request_detail", request_id=request_id))


# ---------------------------------------------------------------------------
# Advanced Donor Appointment Scheduling Routes
# ---------------------------------------------------------------------------
@app.route("/schedules")
@login_required
def schedules_page():
    user = session["user"]
    items = []
    donors_list = []
    try:
        all_items = db_get_schedules_all()
        if user["role"] == "admin":
            items = all_items
            donors_list = [u for u in db_scan_users() if u.get("role") == "donor"]
        else:
            items = [s for s in all_items if s.get("donor_email") == user["email"]]
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return render_template("schedules.html", schedules_list=items, donors_list=donors_list)


@app.route("/schedules/create", methods=["POST"])
@roles_required("donor", "admin")
def create_schedule():
    user = session["user"]
    donor_email = user["email"]
    if user["role"] == "admin":
        selected_email = request.form.get("donor_email", "").strip().lower()
        if selected_email:
            donor_email = selected_email

    donation_type = request.form.get("donation_type", "Whole Blood").strip()
    donation_date = request.form.get("donation_date", "").strip()
    time_slot = request.form.get("time_slot", "").strip()
    center_name = request.form.get("center_name", "").strip()
    city = request.form.get("city", "").strip()
    notes = request.form.get("notes", "").strip()
    eligibility_confirmed = request.form.get("eligibility_confirmed") == "on"

    if not eligibility_confirmed:
        flash("Please confirm the donor eligibility checklist before booking.", "danger")
        return redirect(url_for("schedules_page"))

    if not donation_date or not time_slot or not center_name or not city:
        flash("Please complete all required appointment fields.", "danger")
        return redirect(url_for("schedules_page"))

    if donation_type not in DONATION_TYPES:
        donation_type = "Whole Blood"

    try:
        donor_record = db_get_user(donor_email)
        if not donor_record:
            flash("Selected donor account was not found.", "danger")
            return redirect(url_for("schedules_page"))

        # Check double-booking conflict for the same donor/date/slot
        existing_schedules = db_get_schedules_all()
        conflict = any(
            s.get("donor_email") == donor_email
            and s.get("donation_date") == donation_date
            and s.get("time_slot") == time_slot
            and s.get("status") in ("Scheduled", "Checked In")
            for s in existing_schedules
        )
        if conflict:
            flash(
                f"{donor_record['full_name']} already has an active appointment on {donation_date} ({time_slot}).",
                "warning",
            )
            return redirect(url_for("schedules_page"))

        eligible, elig_msg = is_donor_eligible(donor_record)
        if donation_type == "Whole Blood" and not eligible:
            flash(f"Note: Donor is currently in whole-blood cooldown ({elig_msg}). Appointment saved for review.", "warning")

        schedule_id = f"sch-{uuid.uuid4().hex[:8]}"
        item = {
            "schedule_id": schedule_id,
            "donor_email": donor_record["email"],
            "donor_name": donor_record["full_name"],
            "blood_group": donor_record["blood_group"],
            "donation_type": donation_type,
            "donation_date": donation_date,
            "time_slot": time_slot,
            "center_name": center_name,
            "city": city,
            "status": "Scheduled",
            "eligibility_confirmed": True,
            "notes": notes,
            "created_at": utc_now_iso(),
        }
        db_put_schedule(item)
        ok, sns_msg = publish_sns_notification(
            subject=f"[BloodBridge Appointment {schedule_id}] {donor_record['blood_group']} on {donation_date}",
            message=(
                f"BLOODBRIDGE DONATION APPOINTMENT TICKET\n"
                f"Appointment ID : {schedule_id}\n"
                f"Donor          : {donor_record['full_name']} ({donor_record['blood_group']})\n"
                f"Donation Type  : {donation_type}\n"
                f"Date & Slot    : {donation_date} | {time_slot}\n"
                f"Center         : {center_name}, {city}\n"
                f"Status         : Scheduled"
            ),
        )
        flash(f"Appointment {schedule_id} booked for {donor_record['full_name']} on {donation_date}. {sns_msg}", "success" if ok else "info")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("schedules_page"))


@app.route("/schedules/<schedule_id>/edit", methods=["POST"])
@login_required
def edit_schedule(schedule_id: str):
    user = session["user"]
    try:
        sched = db_get_schedule(schedule_id)
        if not sched:
            flash("Appointment not found.", "warning")
            return redirect(url_for("schedules_page"))

        is_owner = sched.get("donor_email") == user["email"]
        if user["role"] != "admin" and not is_owner:
            flash("You do not have permission to edit this appointment.", "danger")
            return redirect(url_for("schedules_page"))

        if sched.get("status") in ("Completed", "Cancelled") and user["role"] != "admin":
            flash("Completed or cancelled appointments cannot be rescheduled.", "warning")
            return redirect(url_for("schedules_page"))

        donation_date = request.form.get("donation_date", "").strip()
        time_slot = request.form.get("time_slot", "").strip()
        center_name = request.form.get("center_name", "").strip()
        donation_type = request.form.get("donation_type", sched.get("donation_type", "Whole Blood")).strip()
        city = request.form.get("city", "").strip()
        notes = request.form.get("notes", "").strip()

        if not donation_date or not time_slot or not center_name or not city:
            flash("Please complete all appointment fields.", "danger")
            return redirect(url_for("schedules_page"))

        sched["donation_date"] = donation_date
        sched["time_slot"] = time_slot
        sched["center_name"] = center_name
        sched["donation_type"] = donation_type if donation_type in DONATION_TYPES else "Whole Blood"
        sched["city"] = city
        sched["notes"] = notes
        db_put_schedule(sched)
        flash(f"Rescheduled appointment {schedule_id} to {donation_date} ({time_slot}).", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("schedules_page"))


@app.route("/schedules/<schedule_id>/status", methods=["POST"])
@login_required
def update_schedule_status(schedule_id: str):
    user = session["user"]
    new_status = request.form.get("status", "").strip()
    if new_status not in ("Scheduled", "Checked In", "Completed", "Cancelled"):
        flash("Invalid schedule status.", "danger")
        return redirect(url_for("schedules_page"))

    try:
        sched = db_get_schedule(schedule_id)
        if not sched:
            flash("Schedule record not found.", "warning")
            return redirect(url_for("schedules_page"))

        is_owner = sched.get("donor_email") == user["email"]
        if user["role"] != "admin" and not (is_owner and new_status == "Cancelled"):
            flash("Only administrators can check in or complete donations.", "danger")
            return redirect(url_for("schedules_page"))

        if new_status == "Completed" and sched.get("status") != "Completed":
            bg = sched["blood_group"]
            inv = db_get_inventory_item(bg)
            current_units = int(inv.get("units_available", 0)) if inv else 0
            threshold = int(inv.get("min_threshold", 5)) if inv else 5
            db_put_inventory_item(
                {
                    "blood_group": bg,
                    "units_available": current_units + 1,
                    "min_threshold": threshold,
                    "last_updated": utc_now_iso(),
                    "updated_by": user["email"],
                }
            )
            donor = db_get_user(sched["donor_email"])
            if donor:
                donor["last_donation_date"] = today_str()
                donor["donation_count"] = int(donor.get("donation_count", 0)) + 1
                db_put_user(donor)
            flash(f"Added +1 unit to {bg} inventory and recorded donor history.", "info")

        sched["status"] = new_status
        db_put_schedule(sched)
        flash(f"Appointment {schedule_id} marked as {new_status}.", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(url_for("schedules_page"))


@app.route("/schedules/<schedule_id>/delete", methods=["POST"])
@login_required
def delete_schedule(schedule_id: str):
    user = session["user"]
    try:
        sched = db_get_schedule(schedule_id)
        if not sched:
            flash("Schedule record not found.", "warning")
            return redirect(url_for("schedules_page"))

        is_owner = sched.get("donor_email") == user["email"]
        if user["role"] != "admin" and not is_owner:
            flash("You do not have permission to delete this appointment.", "danger")
            return redirect(url_for("schedules_page"))

        db_delete_schedule(schedule_id)
        flash(f"Deleted appointment {schedule_id}.", "info")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")
    return redirect(url_for("schedules_page"))


# ---------------------------------------------------------------------------
# Amazon SNS Broadcast & Subscription Routes
# ---------------------------------------------------------------------------
@app.route("/alerts/broadcast", methods=["POST"])
@roles_required("admin")
def broadcast_alert():
    subject = request.form.get("subject", "BloodBridge Emergency Appeal").strip()
    message = request.form.get("message", "").strip()
    if not message:
        flash("Alert message cannot be empty.", "danger")
        return redirect(url_for("dashboard"))

    ok, sns_msg = publish_sns_notification(subject=subject, message=message)
    flash(sns_msg, "success" if ok else "warning")
    return redirect(url_for("dashboard"))


@app.route("/requests/<request_id>/notify", methods=["POST"])
@login_required
def send_request_ticket_email(request_id: str):
    """Send the actual BloodBridge blood request ticket email via Amazon SNS."""
    user = session["user"]
    try:
        req_item = db_get_request(request_id)
        if not req_item:
            flash("Blood request ticket not found.", "warning")
            return redirect(url_for("requests_page"))

        if user["role"] == "recipient" and req_item.get("recipient_email") != user["email"]:
            flash("You can only send notifications for your own blood requests.", "danger")
            return redirect(url_for("requests_page"))

        matches = find_matching_donors(req_item["blood_group"], req_item.get("city", ""))
        subj, body = format_request_ticket_email(req_item, "Ticket Notification", match_count=len(matches))
        ok, sns_msg = publish_sns_notification(subject=subj, message=body)
        flash(
            f"Ticket email dispatched for {request_id}. {sns_msg}",
            "success" if ok else "warning",
        )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(format_aws_error(exc), "danger")

    return redirect(request.referrer or url_for("request_detail", request_id=request_id))


@app.route("/alerts/subscribe", methods=["POST"])
@login_required
def subscribe_alerts():
    email = request.form.get("email", session["user"]["email"]).strip().lower()
    if not email:
        flash("Please provide an email address.", "danger")
        return redirect(url_for("dashboard"))

    ok, sns_msg = subscribe_email_to_sns(email)
    flash(sns_msg, "success" if ok else "warning")
    return redirect(request.referrer or url_for("dashboard"))


if __name__ == "__main__":
    port = int(os.getenv("PORT", "5000"))
    debug = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug)
