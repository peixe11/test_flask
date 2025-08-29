Este sistema em python com flask permite criar e consultar notificações que são enviadas para filas rabbitmq rodando dentro de um container docker. para usar, primeiro inicie o rabbitmq com o comando docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management. assim, a interface web do rabbitmq fica acessível via http://localhost:15672 , com usuário e senha padrão "guest".

Com o rabbitmq em execução, rode a api com python app.py e os consumidores com python consumer.py. para criar uma notificação, envie uma requisição POST para /api/notificar com o conteúdo e o tipo de notificação, por exemplo sms ou email. a api responde com um traceId, que pode ser usado para consultar o status posteriormente.

Para verificar o status, faça uma requisição GET para /api/notificacao/status/<traceId>, trocando <traceId> pelo valor recebido.

Para testar tudo, você pode usar pytest, executando o comando pytest. resumidamente, inicie o rabbitmq no docker, rode a api e os consumidores, envie notificações e monitore seus status.
