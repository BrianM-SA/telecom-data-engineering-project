import os
import logging
from datetime import datetime, date, timedelta
from flask import Flask, jsonify, request, render_template
from cassandra.cluster import Cluster
from cassandra.policies import RoundRobinPolicy
from cassandra.query import SimpleStatement
from datetime import date, datetime
from cassandra.util import Date as CassandraDate


from dotenv import load_dotenv
load_dotenv()

# ─────────────────────────────────────────────
# Logging — unchanged
# ─────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger("cdr-api")

app = Flask(__name__)

@app.route("/")
def index():
    return render_template("index.html")

# ─────────────────────────────────────────────
# ScyllaDB Config — unchanged
# ─────────────────────────────────────────────
SCYLLA_HOST = os.getenv("SCYLLA_HOST", "scylladb")
SCYLLA_PORT = int(os.getenv("SCYLLA_PORT", 9042))
KEYSPACE    = os.getenv("SCYLLA_KEYSPACE", "wtc_hvs")

# CHANGED: lazy session — avoids crash if ScyllaDB not ready at startup
_session = None

def get_scylla_session():
    global _session
    if _session is None:
        cluster = Cluster(
            [SCYLLA_HOST],
            port=SCYLLA_PORT,
            load_balancing_policy=RoundRobinPolicy(),
            protocol_version=4,
        )
        _session = cluster.connect(KEYSPACE)
        logger.info(f"Connected to ScyllaDB at {SCYLLA_HOST}:{SCYLLA_PORT}")
    return _session


# ─────────────────────────────────────────────
# Helpers — unchanged
# ─────────────────────────────────────────────
def parse_date(dt_str: str) -> date:
    try:
        return datetime.fromisoformat(dt_str).date()
    except Exception:
        return datetime.utcnow().date()

def serialize_row(row):
    result = {}
    for key, value in row._asdict().items():
        if isinstance(value, (datetime, date)):
            result[key] = value.isoformat()
        elif isinstance(value, CassandraDate):
            result[key] = str(value)
        else:
            result[key] = value
    return result

# ─────────────────────────────────────────────
# Scylla Queries — fetch_data_usage bug fixed
# ─────────────────────────────────────────────

def fetch_data_usage(msisdn, start_date, end_date):
    session = get_scylla_session()
    results = []
    
    current = start_date
    while current <= end_date:
        rows = session.execute(
            "SELECT * FROM wtc_hvs.data_usage_daily WHERE msisdn = %s AND summary_date = %s",
            (msisdn, current)
        )
        for r in rows:
            results.append({
                "msisdn":            r.msisdn,
                "summary_date":      str(r.summary_date),
                "usage_type":        r.usage_type,
                "total_up_bytes":    int(r.total_up_bytes or 0),
                "total_down_bytes":  int(r.total_down_bytes or 0),
                "total_bytes":       int(r.total_bytes or 0),
                "cost_zar":          (r.cost_zar_micro or 0) / 1_000_000,
                "cost_wak":          (r.cost_wak_micro or 0) / 1_000_000,
                "record_count":      int(r.record_count or 0)
            })
        current += timedelta(days=1)
    
    return results


def fetch_voice_usage(msisdn: str, start_date: date, end_date: date):
    session = get_scylla_session()

    query = """
        SELECT *
        FROM voice_usage_daily
        WHERE msisdn = %s
        AND summary_date = %s
    """
    stmt = SimpleStatement(query)

    result = []
    current = start_date
    while current <= end_date:
        rows = session.execute(stmt, (msisdn, current))
        for r in rows:
            result.append({
                "msisdn":             r.msisdn,
                "summary_date":       str(r.summary_date),
                "call_type":          r.call_type,
                "total_duration_sec": int(r.total_duration_sec or 0),
                "cost_zar":           (r.cost_zar_micro or 0) / 1_000_000,
                "cost_wak":           (r.cost_wak_micro or 0) / 1_000_000,
                "record_count":       int(r.record_count or 0)
            })
        current += timedelta(days=1)

    return result


# ─────────────────────────────────────────────
# API — unchanged
# ─────────────────────────────────────────────

@app.route("/api/health", methods=["GET"])
def health():
    return jsonify({
        "status":   "healthy",
        "storage":  "scylladb",
        "keyspace": KEYSPACE
    })


@app.route("/api/data_usage", methods=["GET"])
def data_usage():
    try:
        msisdn     = request.args.get("msisdn")
        start_time = request.args.get("start_time")
        end_time   = request.args.get("end_time")

        if not msisdn or not start_time or not end_time:
            return jsonify({"error": "msisdn, start_time, end_time required"}), 400

        start_date = parse_date(start_time)
        end_date   = parse_date(end_time)

        logger.info(f"Query HVS usage for {msisdn} from {start_date} to {end_date}")

        data  = fetch_data_usage(msisdn, start_date, end_date)
        voice = fetch_voice_usage(msisdn, start_date, end_date)

        return jsonify({
                "msisdn":      msisdn,
                "start_time":  start_time,
                "end_time":    end_time,
                "data_usage":  data,
                "voice_usage": voice,
                "summary": {
                    "data_records":   len(data),
                    "voice_records":  len(voice),
                    "unique_towers":  0   # tower data not in HVS layer
                }
        })


    except Exception as e:
        import traceback
        logger.error(traceback.format_exc())
        return jsonify({"error": traceback.format_exc()}), 500


# ─────────────────────────────────────────────
# Main — unchanged
# ─────────────────────────────────────────────
if __name__ == "__main__":
    logger.info("Starting CDR Usage API (Scylla HVS mode)...")
    app.run(host="0.0.0.0", port=5000)
