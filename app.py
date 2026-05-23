from flask import Flask, render_template, request, jsonify
from flask_socketio import SocketIO
import paho.mqtt.client as mqtt
import json
import threading
from datetime import datetime

app = Flask(__name__)
app.config['SECRET_KEY'] = 'secret!'
# Bật logger để theo dõi lỗi kết nối
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading', logger=True, engineio_logger=True)

MQTT_BROKER = "broker.emqx.io"
MQTT_PORT = 1883
TOPIC_DATA = "quantrac/DuLieuCamBien"
TOPIC_CONFIG = "quantrac/CauHinh"
TOPIC_STATUS = "quantrac/TrangThai"

latest_data = {
    "ph": 0.0, "ph_t": 0.0, "ec": 0.0, "res": 0.0,
    "tds": 0.0, "sal": 0.0, "ec_t": 0.0, "chu_ky": 30,
    "t_p": 30, "t_s": 30,
    "status": "Đang khởi động..."
}

history = []
MAX_HISTORY = 100

def on_connect(client, userdata, flags, rc):
    print(f"[MQTT] Connected with result code {rc}")
    client.subscribe(TOPIC_DATA)
    client.subscribe(TOPIC_STATUS)

def on_message(client, userdata, msg):
    global latest_data
    try:
        topic = msg.topic
        payload_str = msg.payload.decode()
        print(f"[MQTT] Received on {topic}")
        
        if topic == TOPIC_DATA:
            payload = json.loads(payload_str)
            latest_data.update(payload)
            
            record = {
                "time": datetime.now().strftime("%H:%M:%S"),
                "ph": payload.get("ph", 0),
                "ec": payload.get("ec", 0),
                "tds": payload.get("tds", 0),
                "res": payload.get("res", 0),
                "sal": payload.get("sal", 0)
            }
            history.insert(0, record)
            if len(history) > MAX_HISTORY: history.pop()
            
            # Gửi dữ liệu tới Web
            socketio.emit('mqtt_update', latest_data)
            
        elif topic == TOPIC_STATUS:
            latest_data["status"] = payload_str
            # Gửi trạng thái tới Web
            socketio.emit('status_update', {"status": payload_str})
            
    except Exception as e:
        print(f"[ERROR] on_message: {e}")

mqtt_client = mqtt.Client()
mqtt_client.on_connect = on_connect
mqtt_client.on_message = on_message

def start_mqtt():
    try:
        mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
        mqtt_client.loop_forever()
    except Exception as e:
        print(f"[ERROR] MQTT Connection: {e}")

@app.route('/')
def index():
    return render_template('index.html', data=latest_data, history=history)

@app.route('/update_config', methods=['POST'])
def update_config():
    try:
        config = {
            "chu_ky": int(request.form.get('chu_ky', 30)),
            "t_p": int(request.form.get('t_p', 30)),
            "t_s": int(request.form.get('t_s', 30))
        }
        mqtt_client.publish(TOPIC_CONFIG, json.dumps(config))
        return jsonify({"status": "success"})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)})

if __name__ == '__main__':
    mqtt_thread = threading.Thread(target=start_mqtt)
    mqtt_thread.daemon = True
    mqtt_thread.start()
    
    # Chạy server với eventlet nếu đã cài đặt, nếu chưa sẽ tự dùng server mặc định
    socketio.run(app, host='0.0.0.0', port=5000, debug=True)
