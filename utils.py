import pika
import json

RABBITMQ_HOST = 'localhost'  

def get_connection():
    return pika.BlockingConnection(pika.ConnectionParameters(host=RABBITMQ_HOST, port=5672))

def publish_message(queue_name, message_dict):
    conn = get_connection()
    ch = conn.channel()
    ch.queue_declare(queue=queue_name, durable=True)
    ch.basic_publish(
        exchange='',
        routing_key=queue_name,
        body=json.dumps(message_dict),
        properties=pika.BasicProperties(delivery_mode=2)  # durável
    )
    conn.close()

def consume(queue_name, callback):
    def _consume():
        conn = get_connection()
        ch = conn.channel()
        ch.queue_declare(queue=queue_name, durable=True)
        ch.basic_qos(prefetch_count=1)
        ch.basic_consume(queue=queue_name, on_message_callback=callback)
        ch.start_consuming()
    import threading
    threading.Thread(target=_consume, daemon=True).start()