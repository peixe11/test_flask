import pika
import json
import threading
import random
import time

RABBIT_HOST = 'localhost'

try:
    with open('status.json', 'r') as f:
        notifications_status = json.load(f)
except FileNotFoundError:
    notifications_status = []

def save_status():
    with open('status.json', 'w') as f:
        json.dump(notifications_status, f)

def processar_entrada():
    def callback(ch, method, properties, body):
        mensagem = json.loads(body)
        traceId = mensagem['traceId']
        mensagemId = mensagem['messageId']
        conteudoMensagem = mensagem['conteudoMensagem']
        tipoNotificacao = mensagem['tipoNotificacao']

        found = False
        for item in notifications_status:
            if item['traceId'] == traceId:
                item.update({
                    'mensagemId': mensagemId,
                    'conteudoMensagem': conteudoMensagem,
                    'tipoNotificacao': tipoNotificacao,
                    'status': 'RECEBIDO'
                })
                found = True
                break
        
        if not found:

            notifications_status.append({
                'traceId': traceId,
                'mensagemId': mensagemId,
                'conteudoMensagem': conteudoMensagem,
                'tipoNotificacao': tipoNotificacao,
                'status': 'RECEBIDO'
            })

        save_status()

        def publish():
            from utils import publish_message
            mensagem_envio = {
                'messageId': mensagemId,
                'conteudoMensagem': conteudoMensagem,
                'tipoNotificacao': tipoNotificacao,
                'traceId': traceId
            }
            publish_message('fila.notificacao.entrada.paulo_bernardes', mensagem_envio)
        threading.Thread(target=publish).start()

        return
    def consume_thread():
        connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBIT_HOST, port=5672))
        channel = connection.channel()
        channel.queue_declare(queue='fila.notificacao.entrada.paulo_bernardes', durable=True)
        channel.basic_qos(prefetch_count=1)
        channel.basic_consume(queue='fila.notificacao.entrada.paulo_bernardes', on_message_callback=callback)
        print('vou consumir')
        channel.start_consuming()

    threading.Thread(target=consume_thread, daemon=True).start()

def processar_retry():
    def callback(ch, method, properties, body):
        mensagem = json.loads(body)
        traceId = mensagem['traceId']
        time.sleep(3)
        if random.uniform(0, 1) < 0.2:
            for item in notifications_status:
                if item['traceId'] == traceId:
                    item['status'] = 'FALHA_FINAL_REPROCESSAMENTO'
                    break
            else:
                notifications_status.append({
                    'traceId': traceId,
                    'mensagemId': mensagem['messageId'],
                    'conteudoMensagem': mensagem['conteudoMensagem'],
                    'tipoNotificacao': mensagem['tipoNotificacao'],
                    'status': 'FALHA_FINAL_REPROCESSAMENTO'
                })
            publish_message('fila.notificacao.dlq.paulo_bernardes', mensagem)
        else:
            for item in notifications_status:
                if item['traceId'] == traceId:
                    item['status'] = 'REPROCESSADO_COM_SUCESSO'
                    break
            else:
                notifications_status.append({
                    'traceId': traceId,
                    'mensagemId': mensagem['messageId'],
                    'conteudoMensagem': mensagem['conteudoMensagem'],
                    'tipoNotificacao': mensagem['tipoNotificacao'],
                    'status': 'REPROCESSADO_COM_SUCESSO'
                })
            publish_message('fila.notificacao.validacao.paulo_bernardes', mensagem)

        save_status()
        ch.basic_ack(delivery_tag=method.delivery_tag)
    def consume_thread():
        connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBIT_HOST, port=5672))
        channel = connection.channel()
        channel.queue_declare(queue='fila.notificacao.retry.paulo_bernardes', durable=True)
        channel.basic_qos(prefetch_count=1)
        channel.basic_consume(queue='fila.notificacao.retry.paulo_bernardes', on_message_callback=callback)
        channel.start_consuming()
    threading.Thread(target=consume_thread, daemon=True).start()

def processar_validacao():
    def callback(ch, method, properties, body):
        print('peguei', body)
        mensagem = json.loads(body)
        traceId = mensagem['traceId']
        for item in notifications_status:
            if item['traceId'] == traceId:
                break
        else:
            notifications_status.append({
                'traceId': traceId,
                'mensagemId': mensagem['messageId'],
                'conteudoMensagem': mensagem['conteudoMensagem'],
                'tipoNotificacao': mensagem['tipoNotificacao']
            })

        for item in notifications_status:
            if item['traceId'] == traceId:
                item['status'] = 'PROCESSANDO'
                break
        else:
            notifications_status.append({
                'traceId': traceId,
                'mensagemId': mensagem['messageId'],
                'conteudoMensagem': mensagem['conteudoMensagem'],
                'tipoNotificacao': mensagem['tipoNotificacao'],
                'status': 'PROCESSANDO'
            })

        save_status()

        time.sleep(random.uniform(0.5, 1))
        for item in notifications_status:
            if item['traceId'] == traceId:
                if random.uniform(0,1) < 0.05:
                    item['status'] = 'FALHA_ENVIO_FINAL'
                    break
        else:
            notifications_status.append({
                'traceId': traceId,
                'mensagemId': mensagem['messageId'],
                'conteudoMensagem': mensagem['conteudoMensagem'],
                'tipoNotificacao': mensagem['tipoNotificacao'],
                'status': 'FALHA_ENVIO_FINAL'
            })
        save_status()

        for item in notifications_status:
            if item['traceId'] == traceId:
                if item['status'] != 'FALHA_ENVIO_FINAL':
                    item['status'] = 'ENVIADO_SUCESSO'
                break

        save_status()

        ch.basic_ack(delivery_tag=method.delivery_tag)

    def consume_thread():
        connection = pika.BlockingConnection(pika.ConnectionParameters(host=RABBIT_HOST, port=5672))
        channel = connection.channel()
        channel.queue_declare(queue='fila.notificacao.validacao.paulo_bernardes', durable=True)
        channel.basic_qos(prefetch_count=1)
        channel.basic_consume(queue='fila.notificacao.validacao.paulo_bernardes', on_message_callback=callback)
        channel.start_consuming()

    threading.Thread(target=consume_thread, daemon=True).start()

if __name__ == '__main__':
    processar_entrada()
    processar_retry()
    processar_validacao()
    import time
    while True:
        time.sleep(10)