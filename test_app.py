import os
import pytest
from unittest.mock import patch
from app import app


#PERMISSAO PRO PYTEST (ele nao consegue usar o with da funcao de notificar)
def garantir_permissoes_diretorio(diretorio='.'):
    perm = os.stat(diretorio).st_mode
    if not perm & 0o400:
        os.chmod(diretorio, perm | 0o400)
    if not perm & 0o200:
        os.chmod(diretorio, perm | 0o200)

@pytest.fixture
def client():
    garantir_permissoes_diretorio()
    with app.test_client() as client:
        yield client

def test_criar_notificacao_success(client):
    payload = {
        "conteudoMensagem": "Mensagem de teste",
        "tipoNotificacao": "SMS"
    }
    
    with patch('app.publish_message') as mock_publish:
        response = client.post('/api/notificar', json=payload)
        assert response.status_code == 202
        data = response.get_json()
        assert data['status'] == 'Accepted'
        assert 'mensagemId' in data
        assert 'traceId' in data
        assert mock_publish.called
        args, _ = mock_publish.call_args
        assert args[0] == 'fila.notificacao.entrada.paulo_bernardes'
        mensagem_enviada = args[1]
        assert mensagem_enviada['conteudoMensagem'] == "Mensagem de teste"
        assert mensagem_enviada['tipoNotificacao'] == "SMS"
        assert 'traceId' in mensagem_enviada