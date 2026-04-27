from flask import Flask, request, jsonify, render_template
from confluent_kafka import Producer
import json
import logging
import time
import mysql.connector
import sys
import os

# Add root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import DB_CONFIG

app = Flask(__name__, template_folder='templates')

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("KafkaAPI")

# Kafka configuration
conf = {
    'bootstrap.servers': '127.0.0.1:9092',
    'client.id': 'flask-producer'
}
def delivery_report(err, msg):
    if err is not None:
        logger.error(f"Message delivery failed: {err}")
    else:
        logger.info(f"Message delivered to {msg.topic()} [{msg.partition()}]")

producer = Producer(conf)

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/submit', methods=['POST'])
def submit():
    data = request.json
    order_id = data.get('id')
    
    # Initialize order in DB with 'pending' status
    try:
        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor()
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
            (order_id, data.get('product'), data.get('email'), 'pending')
        )
        conn.commit()
        cursor.close()
        conn.close()
    except Exception as e:
        logger.error(f"Initial DB error: {e}")

    # Produce to Kafka
    try:
        producer.produce(
            'orders', 
            key=str(order_id), 
            value=json.dumps(data),
            callback=delivery_report
        )
        producer.flush() # Force sending the message
        
        return jsonify({"status": "accepted", "order_id": order_id}), 202
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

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

@app.route('/status/<order_id>')
def status(order_id):
    try:
        conn = mysql.connector.connect(**DB_CONFIG)
        cursor = conn.cursor(dictionary=True)
        cursor.execute("SELECT status FROM orders WHERE order_id = %s", (order_id,))
        result = cursor.fetchone()
        cursor.close()
        conn.close()
        if result:
            return jsonify({"status": result['status']})
        return jsonify({"status": "not_found"}), 404
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

if __name__ == '__main__':
    app.run(port=5002, debug=False)
