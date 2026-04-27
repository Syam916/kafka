from flask import Flask, request, jsonify, render_template
import time
import logging
import mysql.connector
import smtplib
from email.mime.text import MIMEText
import sys
import os

# Add root to path to import config
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import DB_CONFIG, SMTP_CONFIG

app = Flask(__name__, template_folder='templates')

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("SyncAPI")

def save_to_db(data):
    logger.info(f"Saving to database: {data}")
    try:
        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor()
        # Create table if not exists
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                order_id VARCHAR(255) PRIMARY KEY,
                product VARCHAR(255),
                email VARCHAR(255),
                status VARCHAR(50),
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cursor.execute(
            "INSERT INTO orders (order_id, product, email, status) VALUES (%s, %s, %s, %s)",
            (str(time.time()), data.get('product'), data.get('email'), 'completed')
        )
        conn.commit()
        cursor.close()
        conn.close()
    except Exception as e:
        logger.error(f"DB Error: {e}")
        time.sleep(0.5) # Fallback sleep if no DB

def send_email(data):
    logger.info(f"Sending email for: {data}")
    try:
        msg = MIMEText(f"Order confirmed for {data.get('product')}")
        msg['Subject'] = 'Order Confirmation'
        msg['From'] = SMTP_CONFIG['user']
        msg['To'] = data.get('email')

        with smtplib.SMTP(SMTP_CONFIG['server'], SMTP_CONFIG['port']) as server:
            server.starttls()
            server.login(SMTP_CONFIG['user'], SMTP_CONFIG['password'])
            server.send_message(msg)
    except Exception as e:
        logger.error(f"Email Error: {e}")
        time.sleep(0.5) # Fallback sleep if no SMTP

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/orders')
def get_orders():
    try:
        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT * FROM orders ORDER BY created_at DESC")
        orders = cursor.fetchall()
        cursor.close()
        conn.close()
        return jsonify(orders)
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/submit', methods=['POST'])
def submit():
    start_time = time.time()
    data = request.json
    
    # Sequential Processing
    save_to_db(data)
    send_email(data)
    
    end_time = time.time()
    duration = (end_time - start_time) * 1000
    
    return jsonify({
        "status": "success",
        "duration_ms": int(duration)
    }), 200

if __name__ == '__main__':
    app.run(port=5001, debug=False)
