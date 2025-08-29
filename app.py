from flask import Flask, request, jsonify
from uuid import uuid4
import threading
import json
from utils import publish_message
from marshmallow import Schema, fields, ValidationError

app = Flask(__name__)

class NotificacaoSchema(Schema):
    mensagemId = fields.UUID(required=False) 
    conteudoMensagem = fields.String(required=True)
    tipoNotificacao = fields.String(required=True)

@app.route('/api/notificar', methods=['POST'])
def criar_notificacao():
    data = request.get_json()
    schema = NotificacaoSchema()

    try:
        validated_data = schema.load(data)
    except ValidationError as err:
        return jsonify({'errors': err.messages}), 400

    mensagemId = str(validated_data.get('mensagemId')) if validated_data.get('mensagemId') else str(uuid4())
    conteudoMensagem = validated_data['conteudoMensagem']
    tipoNotificacao = validated_data['tipoNotificacao']
    traceId = str(uuid4())
    try:
        with open('status.json', 'r') as f:
            lista_status = json.load(f)
    except FileNotFoundError:
        lista_status = []

    novo_obj = {
        'traceId': traceId,
        'mensagemId': mensagemId,
        'conteudoMensagem': conteudoMensagem,
        'tipoNotificacao': tipoNotificacao,
        'status': 'RECEBIDO'
    }
    encontrado = False
    for item in lista_status:
        if item['traceId'] == traceId:
            item.update(novo_obj)
            encontrado = True
            break
    if not encontrado:
        lista_status.append(novo_obj)

    with open('status.json', 'w') as f:
        json.dump(lista_status, f)

    mensagem = {
        'messageId': mensagemId,
        'conteudoMensagem': conteudoMensagem,
        'tipoNotificacao': tipoNotificacao,
        'traceId': traceId
    }

    threading.Thread(target=publish_message, args=('fila.notificacao.entrada.paulo_bernardes', mensagem)).start()
    return jsonify({'status': 'Accepted', 'mensagemId': mensagemId, 'traceId': traceId}), 202


@app.route('/api/notificacao/status/<traceId>', methods=['GET'])
def obter_status(traceId):
    try:
        with open('status.json', 'r') as f:
            lista_status = json.load(f)
    except FileNotFoundError:
        lista_status = []
    for item in lista_status:
        if item['traceId'] == traceId:
            return jsonify({'traceId': traceId, **item})
    return jsonify({'error': 'Notificação não encontrada'}), 404

if __name__ == '__main__':
    app.run(debug=True, port=5000)