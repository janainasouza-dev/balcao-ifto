"""
CONSUMER — Atendente automático (triagem) do Balcão.

Papel no sistema distribuído:
  1. Consome as filas de cada setor (fila.RA, fila.MT, fila.AE, fila.SEI).
  2. "Processa" cada mensagem (aqui simulado com uma pausa).
  3. Publica o resultado na fila "eventos", que o producer escuta.
  4. Só então confirma a mensagem (ack). Se o consumer cair no meio,
     o RabbitMQ devolve a mensagem para a fila e nada se perde.

Pode haver vários consumers ao mesmo tempo: o RabbitMQ divide as mensagens
entre eles (docker compose up --scale consumer=2).
"""
import json
import os
import socket
import time
from datetime import datetime

import pika

RABBIT_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBIT_USER = os.getenv("RABBITMQ_USER", "balcao")
RABBIT_PASS = os.getenv("RABBITMQ_PASS", "balcao123")
DELAY = float(os.getenv("PROCESSING_DELAY", "2"))

EXCHANGE = "balcao"
QUEUE_EVENTOS = "eventos"
SETORES = ["RA", "MT", "AE", "SEI"]

# Identifica qual container processou (hostname = id curto do container)
WORKER = socket.gethostname()


def conectar():
    params = pika.ConnectionParameters(
        host=RABBIT_HOST,
        credentials=pika.PlainCredentials(RABBIT_USER, RABBIT_PASS),
        heartbeat=60,
    )
    while True:
        try:
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            print(f"[{WORKER}] RabbitMQ indisponível, tentando em 3s...", flush=True)
            time.sleep(3)


def declarar_topologia(ch):
    ch.exchange_declare(exchange=EXCHANGE, exchange_type="direct", durable=True)
    for setor in SETORES:
        ch.queue_declare(queue=f"fila.{setor}", durable=True)
        ch.queue_bind(queue=f"fila.{setor}", exchange=EXCHANGE, routing_key=setor)
    ch.queue_declare(queue=QUEUE_EVENTOS, durable=True)


def processar(ch, method, props, body):
    try:
        msg = json.loads(body)
    except ValueError:
        print(f"[{WORKER}] mensagem inválida descartada", flush=True)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    tipo = msg.get("tipo")
    print(f"[{WORKER}] recebeu {tipo} {msg.get('id')} da {method.routing_key}", flush=True)
    time.sleep(DELAY)  # simula o trabalho de triagem

    if tipo == "senha":
        evento = {"evento": "senha_confirmada", "id": msg["id"]}
    elif tipo == "chamado":
        evento = {"evento": "chamado_triado", "id": msg["id"]}
    else:
        ch.basic_ack(delivery_tag=method.delivery_tag)
        return

    evento["processado_por"] = WORKER
    evento["processado_em"] = datetime.now().isoformat(timespec="seconds")

    ch.basic_publish(
        exchange="",                 # exchange padrão: routing_key = nome da fila
        routing_key=QUEUE_EVENTOS,
        body=json.dumps(evento),
        properties=pika.BasicProperties(delivery_mode=2, content_type="application/json"),
    )
    ch.basic_ack(delivery_tag=method.delivery_tag)  # confirma só depois de concluir
    print(f"[{WORKER}] concluiu {tipo} {msg.get('id')}", flush=True)


def main():
    while True:
        try:
            conn = conectar()
            ch = conn.channel()
            declarar_topologia(ch)
            ch.basic_qos(prefetch_count=1)  # uma mensagem por vez: divide bem entre consumers
            for setor in SETORES:
                ch.basic_consume(queue=f"fila.{setor}", on_message_callback=processar)
            print(f"[{WORKER}] aguardando mensagens nas filas dos setores...", flush=True)
            ch.start_consuming()
        except Exception as e:
            print(f"[{WORKER}] conexão caiu ({e}); reconectando...", flush=True)
            time.sleep(3)


if __name__ == "__main__":
    main()
