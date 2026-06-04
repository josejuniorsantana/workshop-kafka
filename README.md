# Kafka Workshop Demo

Demo pratica e local para um primeiro workshop de Apache Kafka usando Python, `confluent-kafka` e Docker Compose.

O projeto mostra quatro ideias principais:

- Um producer publicando eventos no Kafka.
- Um consumer lendo eventos e exibindo partition, offset, key e payload.
- Replay/reprocessamento usando offsets e `group.id`.
- Uma Saga simples com compensacao quando pagamento ou estoque falham.
- Uma janela visual de carrinho de compras para facilitar a apresentacao.
- Uma janela de monitoramento para acompanhar os topicos Kafka em tempo real.

## Arquitetura da demo

Topicos usados:

- `order.created`
- `payment.approved`
- `payment.failed`
- `stock.reserved`
- `stock.failed`
- `order.confirmed`
- `order.cancelled`

Fluxo feliz:

```text
order.created -> payment.approved -> stock.reserved -> order.confirmed
```

Fluxo com compensacao:

```text
order.created -> payment.failed -> order.cancelled
order.created -> payment.approved -> stock.failed -> order.cancelled
```

## Requisitos

- Python 3.11+
- Docker
- Docker Compose

## 1. Subir Kafka localmente

Na raiz do projeto:

```bash
docker compose up -d
```

Verifique se o container esta rodando:

```bash
docker compose ps
```

O Kafka ficara disponivel em:

```text
localhost:9092
```

Crie os topicos usados na demo:

```bash
python src/setup_topics.py
```

Esse passo evita erros no monitor como `UNKNOWN_TOPIC_OR_PART` quando algum topico da Saga ainda nao recebeu eventos.

## 2. Instalar dependencias Python

Crie e ative um ambiente virtual:

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Linux/macOS:

```bash
python -m venv .venv
source .venv/bin/activate
```

Instale as dependencias:

```bash
pip install -r requirements.txt
```

## 3. Rodar producer e consumer simples

Abra um terminal para o consumer:

```bash
python src/consumer_order_created.py
```

Em outro terminal, publique um pedido:

```bash
python src/producer_order_created.py
```

O consumer deve exibir algo parecido com:

```text
[ORDER CREATED]
partition=0 offset=0 key=ORD-1234-ab12cd payload={...}
```

Rode o producer varias vezes para gerar mais mensagens.

## 4. Usar as janelas visuais do workshop

A forma mais intuitiva para apresentar a demo e usar duas janelas:

- Carrinho de compras: simula o usuario adicionando itens e finalizando o pedido.
- Monitor Kafka e Backend: mostra os eventos passando pelos topicos da Saga.

### Opcao rapida no Windows

Depois de instalar as dependencias, execute:

```powershell
.\start_workshop.ps1
```

Se o PowerShell bloquear scripts locais, use:

```powershell
powershell -ExecutionPolicy Bypass -File .\start_workshop.ps1
```

Esse script:

- sobe o Kafka com Docker Compose;
- abre os servicos da Saga em terminais separados;
- abre a janela do monitor Kafka;
- abre a janela do carrinho de compras.

### Opcao rapida no Linux, macOS ou WSL

Depois de instalar as dependencias, execute:

```bash
chmod +x ./start_workshop.sh
./start_workshop.sh
```

Esse script faz o mesmo fluxo da versao PowerShell:

- sobe o Kafka com Docker Compose;
- espera o Kafka responder;
- abre os servicos da Saga;
- abre a janela do monitor Kafka;
- abre a janela do carrinho de compras.

No Linux, ele tenta usar `gnome-terminal`, `konsole` ou `xterm`.
No macOS, ele tenta usar o `Terminal.app`.
Se nenhum terminal grafico estiver disponivel, o script imprime os comandos para execucao manual.

No Windows com Git Bash, o script usa PowerShell para abrir as janelas e evita a conversao automatica de caminhos do MSYS em comandos `docker exec`.
Se voce rodar comandos `docker exec` manualmente no Git Bash usando caminhos como `/opt/kafka/...`, prefira:

```bash
MSYS_NO_PATHCONV=1 docker exec kafka-workshop /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Na janela do carrinho, ajuste:

```text
Pedidos
Pausa entre pedidos
```

Depois clique em:

```text
Executar roteiro
```

A automacao adiciona itens ao carrinho, finaliza um pedido, aguarda a pausa configurada e repete o fluxo. Depois disso, observe a outra janela mostrando eventos como:

```text
[ORDER CREATED]
[PAYMENT APPROVED]
[STOCK RESERVED]
[ORDER CONFIRMED]
```

Ou, quando houver falha simulada:

```text
[PAYMENT FAILED]
[COMPENSATION TRIGGERED]
[ORDER CANCELLED]
```

### Abrir as janelas manualmente

Antes de abrir as janelas manualmente, garanta que os topicos existem:

```bash
python src/setup_topics.py
```

Terminal 1:

```bash
python src/saga_payment_service.py
```

Terminal 2:

```bash
python src/saga_stock_service.py
```

Terminal 3:

```bash
python src/saga_compensation_service.py
```

Terminal 4:

```bash
python src/kafka_monitor_window.py --latest
```

Terminal 5:

```bash
python src/cart_window.py
```

Use `--latest` no monitor quando quiser ver apenas os novos eventos da apresentacao atual.
Sem `--latest`, o monitor usa `earliest` e tambem mostra eventos antigos, o que e util para falar de replay.

### Roteiro sugerido para apresentacao

1. Abra a janela do carrinho e a janela do monitor lado a lado.
2. Explique que o carrinho representa a aplicacao cliente.
3. Explique que o monitor representa o que esta acontecendo no Kafka e nos servicos backend.
4. Configure `Pedidos` com um numero pequeno, por exemplo `5`.
5. Clique em `Executar roteiro`.
6. Mostre o evento `order.created` nascendo quando o pedido e finalizado.
7. Mostre o servico de pagamento gerando `payment.approved` ou `payment.failed`.
8. Mostre o servico de estoque gerando `stock.reserved` ou `stock.failed`.
9. Quando aparecer `order.confirmed`, explique o fluxo feliz.
10. Quando aparecer `[COMPENSATION TRIGGERED] -> [ORDER CANCELLED]`, explique a compensacao da Saga.

O monitor tambem exibe contadores por topico. Eles ajudam a mostrar que cada acao no carrinho vira uma sequencia de eventos independentes.

## 5. Usar a interface de simulacao via terminal

Para facilitar apresentacoes ao vivo, o projeto tambem tem uma interface simples de terminal para publicar varios pedidos sem repetir comandos.

Execute:

```bash
python src/simulator_orders.py
```

Menu disponivel:

```text
1 - Enviar 1 pedido
2 - Enviar varios pedidos
0 - Sair
```

Voce tambem pode usar o modo batch, ideal para simular muitas chamadas rapidamente:

```bash
python src/simulator_orders.py --orders 20 --interval 0.2
```

Esse comando publica 20 eventos no topico `order.created`, aguardando 0.2 segundo entre cada evento.

## 6. Demonstrar replay/reprocessamento

O consumer usa:

```text
auto.offset.reset=earliest
```

Isso permite consumir desde o inicio quando um novo grupo ainda nao tem offsets gravados.

Para demonstrar replay, altere temporariamente o `GROUP_ID` em `src/consumer_order_created.py`, por exemplo:

```python
GROUP_ID = "order-created-console-replay-1"
```

Depois rode novamente:

```bash
python src/consumer_order_created.py
```

Como esse `group.id` e novo, o Kafka entrega as mensagens antigas desde o primeiro offset disponivel no topico.

Outra opcao, sem editar codigo, e usar um pequeno comando com o CLI do container:

```bash
docker exec -it kafka-workshop /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order.created --from-beginning
```

## 7. Rodar a Saga

Abra tres terminais, um para cada servico:

Terminal 1:

```bash
python src/saga_payment_service.py
```

Terminal 2:

```bash
python src/saga_stock_service.py
```

Terminal 3:

```bash
python src/saga_compensation_service.py
```

Agora publique pedidos em outro terminal:

```bash
python src/producer_order_created.py
```

Ou use o simulador para gerar varios pedidos:

```bash
python src/simulator_orders.py --orders 30 --interval 0.3
```

Execute o producer algumas vezes. Como pagamento e estoque possuem falhas simuladas, voce deve ver alguns fluxos felizes e alguns fluxos compensados.

Logs esperados no fluxo feliz:

```text
[ORDER CREATED]
[PAYMENT APPROVED]
[STOCK RESERVED]
[ORDER CONFIRMED]
```

Logs esperados no fluxo com falha:

```text
[PAYMENT FAILED]
[COMPENSATION TRIGGERED]
[ORDER CANCELLED]
```

Ou:

```text
[PAYMENT APPROVED]
[STOCK FAILED]
[COMPENSATION TRIGGERED]
[ORDER CANCELLED]
```

## 8. Inspecionar topicos com Kafka CLI

Listar topicos:

```bash
docker exec -it kafka-workshop /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Ler eventos de um topico desde o inicio:

```bash
docker exec -it kafka-workshop /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order.cancelled --from-beginning
```

## 9. Limpar ambiente

Parar os containers:

```bash
docker compose down
```

Parar e apagar os dados dos topicos:

```bash
docker compose down -v
```

Se quiser recriar tudo do zero:

```bash
docker compose down -v
docker compose up -d
```

## Observacoes para o workshop

- Esta demo nao usa banco de dados, Schema Registry, Kubernetes ou aplicacao web.
- Os topicos sao criados automaticamente pelo broker para manter a apresentacao simples.
- Os servicos usam `auto.offset.reset=earliest` para facilitar demonstracoes de replay.
- Em producao, voce normalmente usaria estrategias mais rigorosas para idempotencia, retries, dead-letter topics, observabilidade e versionamento de contratos.
