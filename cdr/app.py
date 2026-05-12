import os
import logging
from datetime import datetime
from flask import Flask, jsonify, request, render_template
import psycopg2
from psycopg2.extras import RealDictCursor

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

app = Flask(__name__)

# Database configuration
DB_CONFIG = {
    "host": os.getenv("DB_HOST", "postgres"),
    "port": int(os.getenv("DB_PORT", 5432)),
    "dbname": os.getenv("DB_NAME", "wtc_analytics"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres")
}

def get_db_connection():
    """Establish connection to PostgreSQL"""
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        return conn
    except psycopg2.Error as e:
        logger.error(f"Database connection error: {e}")
        raise

def get_cdr_usage_data(msisdn, start_time, end_time):
    """
    Query CDR data from database for given MSISDN and time range.
    Returns usage data including tower/cell information.
    """
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        # Query CDR voice data
        query = """
            SELECT 
                msisdn,
                tower_id,
                call_type,
                call_duration_sec as duration_seconds,
                dest_nr as destination_number,
                start_time
            FROM cdr_data.cdr_voice
            WHERE msisdn = %s
                AND start_time >= %s
                AND start_time <= %s
            ORDER BY start_time DESC
            LIMIT 10000
        """
        
        cursor.execute(query, (msisdn, start_time, end_time))
        rows = cursor.fetchall()
        cursor.close()
        conn.close()
        
        # Convert to list of dictionaries
        data = [dict(row) for row in rows]
        
        # Serialize datetime objects to ISO format strings
        for record in data:
            if isinstance(record.get('start_time'), datetime):
                record['start_time'] = record['start_time'].isoformat()
        
        return data
    except Exception as e:
        logger.error(f"Error querying CDR data: {e}")
        raise

def get_cdr_data_usage(msisdn, start_time, end_time):
    """
    Query CDR data (data usage) from database for given MSISDN and time range.
    """
    try:
        conn = get_db_connection()
        cursor = conn.cursor(cursor_factory=RealDictCursor)
        
        # Query CDR data usage
        query = """
            SELECT 
                msisdn,
                tower_id,
                up_bytes,
                down_bytes,
                data_type,
                event_datetime as event_time
            FROM cdr_data.cdr_records
            WHERE msisdn = %s
                AND event_datetime >= %s
                AND event_datetime <= %s
            ORDER BY event_datetime DESC
            LIMIT 10000
        """
        
        cursor.execute(query, (msisdn, start_time, end_time))
        rows = cursor.fetchall()
        cursor.close()
        conn.close()
        
        # Convert to list of dictionaries
        data = [dict(row) for row in rows]
        
        # Serialize datetime objects to ISO format strings
        for record in data:
            if isinstance(record.get('event_time'), datetime):
                record['event_time'] = record['event_time'].isoformat()
        
        return data
    except Exception as e:
        logger.error(f"Error querying CDR data usage: {e}")
        raise

def calculate_usage_summary(voice_records, data_records):
    """Calculate summary statistics from CDR records"""
    summary = {
        "total_voice_calls": len(voice_records),
        "total_call_duration_seconds": 0,
        "total_data_up_bytes": 0,
        "total_data_down_bytes": 0,
        "total_data_bytes": 0,
        "unique_towers": set(),
        "call_types": {}
    }
    
    # Process voice records
    for record in voice_records:
        summary["total_call_duration_seconds"] += record.get("duration_seconds", 0) or 0
        
        if record.get("tower_id"):
            summary["unique_towers"].add(record["tower_id"])
        
        call_type = record.get("call_type", "unknown")
        summary["call_types"][call_type] = summary["call_types"].get(call_type, 0) + 1
    
    # Process data records
    for record in data_records:
        summary["total_data_up_bytes"] += record.get("up_bytes", 0) or 0
        summary["total_data_down_bytes"] += record.get("down_bytes", 0) or 0
        
        if record.get("tower_id"):
            summary["unique_towers"].add(record["tower_id"])
    
    summary["total_data_bytes"] = summary["total_data_up_bytes"] + summary["total_data_down_bytes"]
    summary["unique_towers"] = list(summary["unique_towers"])
    
    return summary

@app.route('/')
def index():
    """Render the web interface"""
    return render_template('index.html')

@app.route('/api/data_usage', methods=['GET'])
def get_data_usage():
    """
    REST API endpoint: GET /data_usage
    Query parameters:
        - msisdn: Mobile phone number (required)
        - start_time: ISO format datetime (required) e.g., 2026-05-01T00:00:00
        - end_time: ISO format datetime (required) e.g., 2026-05-04T23:59:59
    
    Returns: JSON with CDR records and usage summary
    """
    try:
        msisdn = request.args.get('msisdn')
        start_time = request.args.get('start_time')
        end_time = request.args.get('end_time')
        
        # Validate required parameters
        if not msisdn or not start_time or not end_time:
            return jsonify({
                "error": "Missing required parameters",
                "required": ["msisdn", "start_time", "end_time"],
                "example": "/api/data_usage?msisdn=1234567890&start_time=2026-05-01T00:00:00&end_time=2026-05-04T23:59:59"
            }), 400
        
        # Validate datetime formats
        try:
            start_dt = datetime.fromisoformat(start_time)
            end_dt = datetime.fromisoformat(end_time)
        except ValueError:
            return jsonify({
                "error": "Invalid datetime format. Use ISO format: YYYY-MM-DDTHH:MM:SS"
            }), 400
        
        if start_dt >= end_dt:
            return jsonify({
                "error": "start_time must be before end_time"
            }), 400
        
        logger.info(f"Querying CDR data for MSISDN={msisdn}, start={start_time}, end={end_time}")
        
        # Fetch CDR records
        voice_records = get_cdr_usage_data(msisdn, start_dt, end_dt)
        data_records = get_cdr_data_usage(msisdn, start_dt, end_dt)
        
        # Calculate usage summary
        summary = calculate_usage_summary(voice_records, data_records)
        
        # Return response
        response = {
            "msisdn": msisdn,
            "start_time": start_time,
            "end_time": end_time,
            "voice_records_count": len(voice_records),
            "data_records_count": len(data_records),
            "summary": summary,
            "voice_records": voice_records,
            "data_records": data_records
        }
        
        logger.info(f"Query returned {len(voice_records)} voice records, {len(data_records)} data records")
        return jsonify(response), 200
        
    except Exception as e:
        logger.error(f"Error in /api/data_usage endpoint: {e}")
        return jsonify({
            "error": "Internal server error",
            "message": str(e)
        }), 500

@app.route('/api/health', methods=['GET'])
def health_check():
    """Health check endpoint"""
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        cursor.execute("SELECT 1")
        cursor.close()
        conn.close()
        
        return jsonify({
            "status": "healthy",
            "database": "connected"
        }), 200
    except Exception as e:
        logger.error(f"Health check failed: {e}")
        return jsonify({
            "status": "unhealthy",
            "database": "disconnected",
            "error": str(e)
        }), 500

@app.errorhandler(404)
def not_found(e):
    return jsonify({
        "error": "Endpoint not found",
        "available_endpoints": [
            "GET / (web interface)",
            "GET /api/health (health check)",
            "GET /api/data_usage (CDR data query)"
        ]
    }), 404

if __name__ == '__main__':
    logger.info("Starting CDR Usage API service...")
    app.run(host='0.0.0.0', port=5000, debug=False)
