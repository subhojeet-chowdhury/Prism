"""
DCR Dashboard — app.py
Flask application for the Data Change Request monitoring dashboard.

Pages:
  /                       → Dashboard home: stats cards + recent requests table
  /requests               → Full paginated requests listing with filters
  /request/<id>           → Request detail: info + sub-requests tree + timeline
  /sub-request/<id>       → Sub-request detail: fields + workflow + full log
  /api/stats              → JSON: live stats for the header cards
  /api/request/<id>/logs  → JSON: log entries for a specific entity (SSE-friendly)
"""

import os
import json
from datetime import datetime, timezone
from functools import wraps

import boto3
from boto3.dynamodb.conditions import Key, Attr
from botocore.exceptions import ClientError
from flask import (
    Flask, render_template, jsonify, request,
    abort, redirect, url_for
)
from dotenv import load_dotenv

load_dotenv()

# ── Flask app ─────────────────────────────────────────────────────────────────
app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY", "dev-secret-key")

# ── Config ────────────────────────────────────────────────────────────────────
AWS_REGION          = os.environ.get("AWS_REGION", "ap-south-1")
REQUESTS_TABLE      = os.environ.get("DDB_REQUESTS_TABLE",     "email_requests")
SUB_REQUESTS_TABLE  = os.environ.get("DDB_SUB_REQUESTS_TABLE", "sub_requests")
LOG_TABLE           = os.environ.get("DDB_LOG_TABLE",           "request_processing_log")
PAGE_SIZE           = int(os.environ.get("PAGE_SIZE", "20"))
AUTO_REFRESH        = int(os.environ.get("AUTO_REFRESH_SECONDS", "15"))

# ── DynamoDB resource (high-level) ────────────────────────────────────────────
dynamodb = boto3.resource(
    "dynamodb",
    region_name=AWS_REGION,
    aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID") or None,
    aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY") or None,
)

tbl_requests     = dynamodb.Table(REQUESTS_TABLE)
tbl_sub_requests = dynamodb.Table(SUB_REQUESTS_TABLE)
tbl_logs         = dynamodb.Table(LOG_TABLE)


# ══════════════════════════════════════════════════════════════════════════════
# DATA HELPERS
# ══════════════════════════════════════════════════════════════════════════════

STATUS_ORDER = [
    "INGESTED", "PII_MASKED", "CLASSIFIED",
    "REHYDRATED", "WORKFLOW_STARTED", "IN_PROGRESS",
    "COMPLETED", "FAILED", "NEEDS_REVIEW",
]

STATUS_COLOR = {
    "INGESTED":         "status-ingested",
    "PII_MASKED":       "status-pii",
    "CLASSIFIED":       "status-classified",
    "REHYDRATED":       "status-rehydrated",
    "WORKFLOW_STARTED": "status-workflow",
    "IN_PROGRESS":      "status-inprogress",
    "COMPLETED":        "status-completed",
    "FAILED":           "status-failed",
    "NEEDS_REVIEW":     "status-review",
}

REQUEST_TYPE_ICON = {
    "PERSONAL_INFO":    "user",
    "SALARY_CHANGE":    "dollar-sign",
    "ROLE_TRANSFER":    "briefcase",
    "LEAVE_ADJUSTMENT": "calendar",
    "TERMINATION":      "x-circle",
}

def _fmt_ts(iso_str):
    """ISO timestamp → human-readable string. Returns '' if None."""
    if not iso_str:
        return ""
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        return dt.strftime("%d %b %Y, %H:%M:%S UTC")
    except Exception:
        return iso_str

def _time_ago(iso_str):
    """Return e.g. '3 minutes ago' from an ISO timestamp."""
    if not iso_str:
        return ""
    try:
        dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00"))
        diff = datetime.now(timezone.utc) - dt
        s = int(diff.total_seconds())
        if s < 60:
            return f"{s}s ago"
        elif s < 3600:
            return f"{s // 60}m ago"
        elif s < 86400:
            return f"{s // 3600}h ago"
        else:
            return f"{s // 86400}d ago"
    except Exception:
        return ""

def _enrich_request(item):
    """Add computed display fields to an email_requests item."""
    item["status_class"]  = STATUS_COLOR.get(item.get("status", ""), "status-ingested")
    item["ingested_fmt"]  = _fmt_ts(item.get("ingested_at"))
    item["updated_fmt"]   = _fmt_ts(item.get("updated_at"))
    item["time_ago"]      = _time_ago(item.get("ingested_at"))
    item["sub_count"]     = len(item.get("sub_request_ids") or [])
    item["attach_count"]  = len(item.get("attachments") or [])
    return item

def _enrich_sub(item):
    """Add computed display fields to a sub_requests item."""
    item["status_class"]  = STATUS_COLOR.get(item.get("status", ""), "status-ingested")
    item["created_fmt"]   = _fmt_ts(item.get("created_at"))
    item["updated_fmt"]   = _fmt_ts(item.get("updated_at"))
    item["completed_fmt"] = _fmt_ts(item.get("completed_at"))
    item["time_ago"]      = _time_ago(item.get("created_at"))
    item["type_icon"]     = REQUEST_TYPE_ICON.get(item.get("request_type", ""), "file")
    # Pretty-print extracted_fields map
    ef = item.get("extracted_fields") or {}
    item["extracted_fields_display"] = ef if isinstance(ef, dict) else {}
    return item

def _enrich_log(item):
    """Add computed display fields to a log entry."""
    item["ts_fmt"]    = _fmt_ts(item.get("timestamp"))
    item["time_ago"]  = _time_ago(item.get("timestamp"))
    item["has_error"] = bool(item.get("error_code"))
    return item


# ── DynamoDB queries ──────────────────────────────────────────────────────────

def get_all_requests(status_filter=None, last_key=None):
    """
    Scan email_requests (or query gsi_status_date if filtering by status).
    Returns (items, next_key).
    """
    kwargs = {"Limit": PAGE_SIZE}
    if last_key:
        kwargs["ExclusiveStartKey"] = last_key

    try:
        if status_filter and status_filter != "ALL":
            resp = tbl_requests.query(
                IndexName="gsi_status_date",
                KeyConditionExpression=Key("status").eq(status_filter),
                ScanIndexForward=False,
                **kwargs,
            )
        else:
            resp = tbl_requests.scan(
                FilterExpression=Attr("request_id").exists(),
                **kwargs,
            )
        items    = [_enrich_request(i) for i in resp.get("Items", [])]
        next_key = resp.get("LastEvaluatedKey")
        # Sort by ingested_at desc when scanning (scan has no guaranteed order)
        if not status_filter or status_filter == "ALL":
            items.sort(key=lambda x: x.get("ingested_at", ""), reverse=True)
        return items, next_key
    except ClientError as e:
        app.logger.error(f"get_all_requests error: {e}")
        return [], None


def get_request(request_id):
    """Fetch a single email_requests row by PK."""
    try:
        resp = tbl_requests.get_item(Key={"request_id": request_id})
        item = resp.get("Item")
        return _enrich_request(item) if item else None
    except ClientError as e:
        app.logger.error(f"get_request error: {e}")
        return None


def get_sub_requests_for_email(request_id):
    """
    Fetch all sub_requests for a given parent request_id
    using gsi_by_parent (PK=request_id, SK=created_at).
    """
    try:
        resp = tbl_sub_requests.query(
            IndexName="gsi_by_parent",
            KeyConditionExpression=Key("request_id").eq(request_id),
            ScanIndexForward=True,
        )
        return [_enrich_sub(i) for i in resp.get("Items", [])]
    except ClientError as e:
        app.logger.error(f"get_sub_requests_for_email error: {e}")
        return []


def get_sub_request(sub_request_id):
    """Fetch a single sub_requests row by PK."""
    try:
        resp = tbl_sub_requests.get_item(Key={"sub_request_id": sub_request_id})
        item = resp.get("Item")
        return _enrich_sub(item) if item else None
    except ClientError as e:
        app.logger.error(f"get_sub_request error: {e}")
        return None


def get_logs_for_entity(entity_id, limit=100):
    """
    Fetch log entries for a given entity_id (request or sub-request)
    using gsi_by_entity (PK=entity_id, SK=timestamp).
    Sorted oldest-first so the UI shows a natural timeline.
    """
    try:
        resp = tbl_logs.query(
            IndexName="gsi_by_entity",
            KeyConditionExpression=Key("entity_id").eq(entity_id),
            ScanIndexForward=True,
            Limit=limit,
        )
        return [_enrich_log(i) for i in resp.get("Items", [])]
    except ClientError as e:
        app.logger.error(f"get_logs_for_entity error: {e}")
        return []


def get_dashboard_stats():
    """
    Compute counts for the header stat cards.
    Uses targeted queries on gsi_status_date for each status bucket.
    Falls back to 0 on any error.
    """
    stats = {
        "total": 0,
        "ingested": 0,
        "in_progress": 0,
        "completed": 0,
        "failed": 0,
        "needs_review": 0,
    }
    # Count by status using gsi_status_date
    status_map = {
        "ingested":    ["INGESTED", "PII_MASKED"],
        "in_progress": ["CLASSIFIED", "REHYDRATED", "WORKFLOW_STARTED", "IN_PROGRESS"],
        "completed":   ["COMPLETED"],
        "failed":      ["FAILED"],
        "needs_review":["NEEDS_REVIEW"],
    }
    try:
        total_resp   = tbl_requests.scan(Select="COUNT")
        stats["total"] = total_resp.get("Count", 0)

        for key, statuses in status_map.items():
            count = 0
            for s in statuses:
                try:
                    r = tbl_requests.query(
                        IndexName="gsi_status_date",
                        KeyConditionExpression=Key("status").eq(s),
                        Select="COUNT",
                    )
                    count += r.get("Count", 0)
                except Exception:
                    pass
            stats[key] = count
    except ClientError as e:
        app.logger.error(f"get_dashboard_stats error: {e}")

    return stats


def get_recent_logs(limit=50):
    """
    Fetch most recent log entries across all entities using gsi_by_stage.
    Used for the activity feed on the dashboard home.
    """
    entries = []
    for stage in ["INGESTED", "PII_MASKED", "CLASSIFIED", "COMPLETED", "FAILED"]:
        try:
            resp = tbl_logs.query(
                IndexName="gsi_by_stage",
                KeyConditionExpression=Key("stage").eq(stage),
                ScanIndexForward=False,
                Limit=10,
            )
            entries.extend([_enrich_log(i) for i in resp.get("Items", [])])
        except Exception:
            pass
    # Sort by timestamp desc, take top N
    entries.sort(key=lambda x: x.get("timestamp", ""), reverse=True)
    return entries[:limit]


# ══════════════════════════════════════════════════════════════════════════════
# TEMPLATE FILTERS
# ══════════════════════════════════════════════════════════════════════════════

@app.template_filter("fmt_ts")
def fmt_ts_filter(s):
    return _fmt_ts(s)

@app.template_filter("time_ago")
def time_ago_filter(s):
    return _time_ago(s)

@app.template_filter("pretty_json")
def pretty_json_filter(d):
    if not d:
        return "{}"
    if isinstance(d, str):
        try:
            d = json.loads(d)
        except Exception:
            return d
    return json.dumps(d, indent=2, default=str)

@app.template_filter("truncate_id")
def truncate_id_filter(s, length=8):
    return (s or "")[:length].upper()


# ══════════════════════════════════════════════════════════════════════════════
# ROUTES
# ══════════════════════════════════════════════════════════════════════════════

@app.route("/")
def dashboard():
    """Home dashboard — stats + recent requests + activity feed."""
    stats        = get_dashboard_stats()
    recent, _    = get_all_requests(last_key=None)
    recent       = recent[:10]
    activity     = get_recent_logs(limit=30)
    return render_template(
        "dashboard.html",
        stats=stats,
        recent_requests=recent,
        activity=activity,
        auto_refresh=AUTO_REFRESH,
        page_title="Dashboard",
    )


@app.route("/requests")
def requests_list():
    """Paginated, filterable listing of all email requests."""
    status_filter = request.args.get("status", "ALL")
    page          = int(request.args.get("page", 1))
    # DynamoDB pagination uses LastEvaluatedKey, not numeric pages.
    # We support basic next/prev via a token passed in query string.
    last_key_raw  = request.args.get("last_key")
    last_key      = json.loads(last_key_raw) if last_key_raw else None

    items, next_key = get_all_requests(status_filter=status_filter, last_key=last_key)

    next_key_str = json.dumps(next_key) if next_key else None

    return render_template(
        "requests_list.html",
        requests=items,
        status_filter=status_filter,
        next_key=next_key_str,
        page=page,
        auto_refresh=AUTO_REFRESH,
        page_title="All Requests",
        status_options=["ALL"] + STATUS_ORDER,
    )


@app.route("/request/<request_id>")
def request_detail(request_id):
    """
    Detail view for one email request.
    Shows: metadata, attachments, sub-requests tree, full timeline.
    """
    req = get_request(request_id)
    if not req:
        abort(404)

    sub_requests = get_sub_requests_for_email(request_id)
    logs         = get_logs_for_entity(request_id)

    # Build pipeline progress steps for the visual stepper
    pipeline_steps = [
        ("INGESTED",         "Ingested",          "mail"),
        ("PII_MASKED",       "PII Masked",         "shield"),
        ("CLASSIFIED",       "Classified",         "cpu"),
        ("REHYDRATED",       "Rehydrated",         "refresh-cw"),
        ("WORKFLOW_STARTED", "Workflow Started",   "play-circle"),
        ("IN_PROGRESS",      "In Progress",        "loader"),
        ("COMPLETED",        "Completed",          "check-circle"),
    ]
    current_status  = req.get("status", "INGESTED")
    completed_steps = set()
    for s in STATUS_ORDER:
        completed_steps.add(s)
        if s == current_status:
            break

    return render_template(
        "request_detail.html",
        req=req,
        sub_requests=sub_requests,
        logs=logs,
        pipeline_steps=pipeline_steps,
        completed_steps=completed_steps,
        current_status=current_status,
        auto_refresh=AUTO_REFRESH,
        page_title=f"Request {request_id[:8].upper()}",
    )


@app.route("/sub-request/<sub_request_id>")
def sub_request_detail(sub_request_id):
    """
    Detail view for one sub-request.
    Shows: type, employee, extracted fields, workflow node, full log timeline.
    """
    sub = get_sub_request(sub_request_id)
    if not sub:
        abort(404)

    logs         = get_logs_for_entity(sub_request_id)
    parent_id    = sub.get("request_id", "")
    parent       = get_request(parent_id) if parent_id else None

    # Sub-request workflow steps vary by type
    workflow_steps = {
        "PERSONAL_INFO":    ["Validate Employee", "Verify Changes", "Update HRIS", "Notify HR", "Complete"],
        "SALARY_CHANGE":    ["Validate Employee", "Approval Check", "Awaiting Approval", "Update Payroll", "Notify Finance", "Complete"],
        "ROLE_TRANSFER":    ["Validate Employee", "Validate Dept", "Update Org", "Update Access", "Notify Manager", "Complete"],
        "LEAVE_ADJUSTMENT": ["Validate Employee", "Check Policy", "Calculate Balance", "Update Leave System", "Notify Employee", "Complete"],
        "TERMINATION":      ["Validate Employee", "Validate Exit Date", "Trigger Offboarding", "Revoke Access", "Calculate Settlement", "Complete"],
    }
    req_type  = sub.get("request_type", "PERSONAL_INFO")
    steps     = workflow_steps.get(req_type, ["Started", "Complete"])
    curr_node = sub.get("current_node", "")

    return render_template(
        "sub_request_detail.html",
        sub=sub,
        parent=parent,
        logs=logs,
        workflow_steps=steps,
        current_node=curr_node,
        auto_refresh=AUTO_REFRESH,
        page_title=f"Sub-Request {sub_request_id[:8].upper()}",
    )


# ── API endpoints ─────────────────────────────────────────────────────────────

@app.route("/api/stats")
def api_stats():
    """Live stats for dashboard cards — called by JS auto-refresh."""
    return jsonify(get_dashboard_stats())


@app.route("/api/request/<request_id>/logs")
def api_request_logs(request_id):
    """Return latest logs for a request — used for live timeline refresh."""
    logs = get_logs_for_entity(request_id)
    return jsonify(logs)


@app.route("/api/sub-request/<sub_request_id>/logs")
def api_sub_request_logs(sub_request_id):
    """Return latest logs for a sub-request."""
    logs = get_logs_for_entity(sub_request_id)
    return jsonify(logs)


@app.route("/api/request/<request_id>/status")
def api_request_status(request_id):
    """Return current status of a request — for live polling."""
    req = get_request(request_id)
    if not req:
        return jsonify({"error": "not found"}), 404
    return jsonify({
        "status":      req.get("status"),
        "updated_at":  req.get("updated_at"),
        "updated_fmt": req.get("updated_fmt"),
        "time_ago":    req.get("time_ago"),
    })


# ── Error handlers ────────────────────────────────────────────────────────────

@app.errorhandler(404)
def not_found(e):
    return render_template("error.html", code=404,
                           message="Request not found."), 404

@app.errorhandler(500)
def server_error(e):
    return render_template("error.html", code=500,
                           message="Something went wrong on our end."), 500


# ── Dev runner ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    port  = int(os.environ.get("FLASK_PORT", 5000))
    debug = os.environ.get("FLASK_DEBUG", "true").lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug)
