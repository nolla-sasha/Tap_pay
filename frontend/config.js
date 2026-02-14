const BACKEND_PORT = 9272;
const BACKEND_HOST = (window.location.hostname === 'localhost' || window.location.hostname === '127.0.0.1')
  ? 'localhost'
  : window.location.hostname;
const BACKEND_URL = `http://${BACKEND_HOST}:${BACKEND_PORT}`;

const MQTT_BROKER = 'wss://broker.hivemq.com:8884/mqtt';
const MQTT_TOPIC_PREFIX = 'rfid/edouard/';

// Configuration for different environments
const config = {
  getBackendUrl: () => BACKEND_URL,
  getMqttPrefix: () => MQTT_TOPIC_PREFIX
};
