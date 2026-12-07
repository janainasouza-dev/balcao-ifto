"""
PRODUCER — API do Balcão de Atendimento.

Papel no sistema distribuído:
  1. Recebe as ações dos alunos (retirar senha, abrir chamado) via HTTP.
  2. PUBLICA uma mensagem no RabbitMQ (exchange "balcao", routing key = setor).
  3. Escuta a fila "eventos", onde o consumer devolve o resultado do
     processamento, e atualiza o estado que o front-end exibe.
  4. Serve o próprio index.html (o hub).

O estado fica em memória (o enunciado dispensa banco de dados).
"""
import json
import os
import threading
import time
import uuid

import pika
from flask import Flask, g, jsonify, request

RABBIT_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBIT_USER = os.getenv("RABBITMQ_USER", "balcao")
RABBIT_PASS = os.getenv("RABBITMQ_PASS", "balcao123")

EXCHANGE = "balcao"
QUEUE_EVENTOS = "eventos"

SETORES = {
    "RA": "Registros Acadêmicos",
    "MT": "Matrícula",
    "AE": "Assistência Estudantil",
    "SEI": "Processos (SEI)",
}

# Categoria do chamado -> setor responsável (define a routing key)
CATEGORIA_SETOR = {
    "Histórico escolar": "RA",
    "Declaração de matrícula": "MT",
    "Trancamento / Aproveitamento": "RA",
    "Dúvida sobre requerimento": "SEI",
    "Outro": "RA",
}

STATUS_VALIDOS = {"aberto", "andamento", "respondido"}

app = Flask(__name__, static_folder="static", static_url_path="")
lock = threading.Lock()


# ----------------------------------------------------------------------------
# RabbitMQ
# ----------------------------------------------------------------------------
def conectar(tentativas=None):
    """Conecta ao RabbitMQ. tentativas=None -> insiste para sempre."""
    params = pika.ConnectionParameters(
        host=RABBIT_HOST,
        credentials=pika.PlainCredentials(RABBIT_USER, RABBIT_PASS),
        heartbeat=30,
    )
    n = 0
    while True:
        try:
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            n += 1
            if tentativas is not None and n >= tentativas:
                raise
            print("[producer] RabbitMQ indisponível, tentando em 3s...", flush=True)
            time.sleep(3)


def declarar_topologia(ch):
    """Exchange direct + uma fila durável por setor + fila de eventos.
    Declarar é idempotente: producer e consumer fazem o mesmo."""
    ch.exchange_declare(exchange=EXCHANGE, exchange_type="direct", durable=True)
    for setor in SETORES:
        ch.queue_declare(queue=f"fila.{setor}", durable=True)
        ch.queue_bind(queue=f"fila.{setor}", exchange=EXCHANGE, routing_key=setor)
    ch.queue_declare(queue=QUEUE_EVENTOS, durable=True)


def publicar(setor, mensagem):
    conn = conectar(tentativas=3)
    try:
        ch = conn.channel()
        declarar_topologia(ch)
        ch.basic_publish(
            exchange=EXCHANGE,
            routing_key=setor,
            body=json.dumps(mensagem),
            properties=pika.BasicProperties(
                delivery_mode=2,  # mensagem persistente (sobrevive a restart do broker)
                content_type="application/json",
            ),
        )
        print(f"[producer] publicou {mensagem['tipo']} {mensagem['id']} -> {setor}", flush=True)
    finally:
        conn.close()


# ----------------------------------------------------------------------------
# Estado em memória
# ----------------------------------------------------------------------------
senhas = [
    {"id": 1, "numero": "RA-006", "setor": "RA", "aluno_id": "seed", "nome": "Aluno #4521",
     "confirmada": True, "status": "aguardando", "processado_por": "seed"},
    {"id": 2, "numero": "MT-002", "setor": "MT", "aluno_id": "seed", "nome": "Aluno #7783",
     "confirmada": True, "status": "aguardando", "processado_por": "seed"},
]
chamados = [
    {"id": "CH-1002", "aluno_id": "seed", "aluno": "Aluno #9902", "categoria": "Declaração de matrícula",
     "assunto": "Declaração para estágio",
     "desc": "Preciso da declaração de matrícula para o RH da empresa.",
     "status": "respondido", "resposta": "Declaração emitida e enviada para o seu e-mail institucional.",
     "setor": "MT", "processado_por": "seed"},
    {"id": "CH-1001", "aluno_id": "seed", "aluno": "Aluno #4521", "categoria": "Histórico escolar",
     "assunto": "Solicito histórico atualizado",
     "desc": "Preciso do histórico para comprovar disciplinas cursadas.",
     "status": "andamento", "resposta": None, "setor": "RA", "processado_por": "seed"},
]
ctl = {
    "chamando": None,  # senha sendo atendida agora
    "seq_senha": 3,
    "seq_chamado": 1003,
    "contadores": {"RA": 6, "MT": 2, "AE": 0, "SEI": 1},
}


def nome_do(aluno_id):
    return "Aluno #" + aluno_id[:4].upper()


def ser_senha(s, aluno_id):
    return {
        "id": s["id"], "numero": s["numero"], "setor": s["setor"], "nome": s["nome"],
        "mine": s["aluno_id"] == aluno_id, "confirmada": s["confirmada"],
        "processado_por": s.get("processado_por"),
    }


def ser_chamado(c, aluno_id):
    return {
        "id": c["id"], "aluno": c["aluno"], "categoria": c["categoria"], "assunto": c["assunto"],
        "desc": c["desc"], "status": c["status"], "resposta": c["resposta"], "setor": c["setor"],
        "processado_por": c.get("processado_por"), "mine": c["aluno_id"] == aluno_id,
    }


# ----------------------------------------------------------------------------
# Consumo dos eventos devolvidos pelo consumer
# ----------------------------------------------------------------------------
def aplicar_evento(ev):
    with lock:
        if ev.get("evento") == "senha_confirmada":
            for s in senhas:
                if s["id"] == ev.get("id"):
                    s["confirmada"] = True
                    s["processado_por"] = ev.get("processado_por")
        elif ev.get("evento") == "chamado_triado":
            for c in chamados:
                # só avança se ninguém do balcão já mexeu no status
                if c["id"] == ev.get("id") and c["status"] == "aberto":
                    c["status"] = "andamento"
                    c["processado_por"] = ev.get("processado_por")


def tratar_evento(ch, method, props, body):
    try:
        aplicar_evento(json.loads(body))
    except (ValueError, TypeError):
        print("[producer] evento inválido ignorado", flush=True)
    ch.basic_ack(delivery_tag=method.delivery_tag)


def escutar_eventos():
    while True:
        try:
            conn = conectar()
            ch = conn.channel()
            declarar_topologia(ch)
            ch.basic_consume(queue=QUEUE_EVENTOS, on_message_callback=tratar_evento)
            print("[producer] escutando a fila 'eventos'", flush=True)
            ch.start_consuming()
        except Exception as e:  # reconecta se o broker cair
            print(f"[producer] conexão de eventos caiu ({e}); reconectando...", flush=True)
            time.sleep(3)


# ----------------------------------------------------------------------------
# Identificação do aluno por cookie (sem localStorage)
# ----------------------------------------------------------------------------
@app.before_request
def identificar():
    g.aluno_id = request.cookies.get("aluno_id") or uuid.uuid4().hex[:12]
    g.cookie_novo = "aluno_id" not in request.cookies


@app.after_request
def finalizar(resp):
    if g.get("cookie_novo"):
        resp.set_cookie("aluno_id", g.aluno_id, max_age=60 * 60 * 24 * 365,
                        httponly=True, samesite="Lax")
    if request.path.startswith("/api/"):
        resp.headers["Cache-Control"] = "no-store"
    return resp


# ----------------------------------------------------------------------------
# Rotas
# ----------------------------------------------------------------------------
@app.get("/")
def index():
    return app.send_static_file("index.html")


@app.get("/api/estado")
def estado():
    me = g.aluno_id
    with lock:
        fila = [s for s in senhas if s["confirmada"] and s["status"] == "aguardando"]
        minha = next((s for s in senhas
                      if s["aluno_id"] == me and s["status"] in ("aguardando", "chamada")), None)
        return jsonify({
            "queue": [ser_senha(s, me) for s in fila],
            "calling": ser_senha(ctl["chamando"], me) if ctl["chamando"] else None,
            "myTicket": ser_senha(minha, me) if minha else None,
            "pendentes": sum(1 for s in senhas if not s["confirmada"]),
            "chamados": [ser_chamado(c, me) for c in chamados],
        })


@app.post("/api/senhas")
def tirar_senha():
    dados = request.get_json(silent=True) or {}
    setor = dados.get("setor")
    if setor not in SETORES:
        return jsonify(erro="Setor inválido."), 400
    with lock:
        if any(s["aluno_id"] == g.aluno_id and s["status"] in ("aguardando", "chamada") for s in senhas):
            return jsonify(erro="Você já está na fila."), 409
        ctl["contadores"][setor] += 1
        numero = f"{setor}-{ctl['contadores'][setor]:03d}"
        senha = {"id": ctl["seq_senha"], "numero": numero, "setor": setor, "aluno_id": g.aluno_id,
                 "nome": nome_do(g.aluno_id), "confirmada": False, "status": "aguardando",
                 "processado_por": None}
        ctl["seq_senha"] += 1
        senhas.append(senha)
    try:
        publicar(setor, {"tipo": "senha", "id": senha["id"], "numero": numero, "setor": setor})
    except Exception as e:
        with lock:
            senhas.remove(senha)
        print(f"[producer] falha ao publicar: {e}", flush=True)
        return jsonify(erro="Mensageria indisponível. Tente novamente."), 503
    return jsonify(numero=numero), 201


@app.post("/api/chamados")
def abrir_chamado():
    dados = request.get_json(silent=True) or {}
    assunto = (dados.get("assunto") or "").strip()[:120]
    if not assunto:
        return jsonify(erro="Preencha o assunto do chamado."), 400
    categoria = dados.get("categoria") if dados.get("categoria") in CATEGORIA_SETOR else "Outro"
    desc = (dados.get("desc") or "").strip()[:1000] or "(sem descrição adicional)"
    setor = CATEGORIA_SETOR[categoria]
    with lock:
        cid = f"CH-{ctl['seq_chamado']}"
        ctl["seq_chamado"] += 1
        chamado = {"id": cid, "aluno_id": g.aluno_id, "aluno": nome_do(g.aluno_id),
                   "categoria": categoria, "assunto": assunto, "desc": desc, "status": "aberto",
                   "resposta": None, "setor": setor, "processado_por": None}
        chamados.insert(0, chamado)
    try:
        publicar(setor, {"tipo": "chamado", "id": cid, "categoria": categoria,
                         "assunto": assunto, "setor": setor})
    except Exception as e:
        with lock:
            chamados.remove(chamado)
        print(f"[producer] falha ao publicar: {e}", flush=True)
        return jsonify(erro="Mensageria indisponível. Tente novamente."), 503
    return jsonify(id=cid), 201


# --- Ações do atendente (operam sobre o estado já processado) ---------------
@app.post("/api/servidor/chamar")
def chamar_proximo():
    setor = (request.get_json(silent=True) or {}).get("setor")
    if setor not in SETORES:
        return jsonify(erro="Setor inválido."), 400
    with lock:
        prox = next((s for s in senhas if s["setor"] == setor and s["confirmada"]
                     and s["status"] == "aguardando"), None)
        if not prox:
            return jsonify(erro=f"Ninguém aguardando no setor {SETORES[setor]}."), 404
        if ctl["chamando"]:
            ctl["chamando"]["status"] = "encerrada"
        prox["status"] = "chamada"
        ctl["chamando"] = prox
    return jsonify(numero=prox["numero"])


@app.post("/api/servidor/encerrar")
def encerrar():
    with lock:
        if not ctl["chamando"]:
            return jsonify(erro="Nenhum atendimento em andamento."), 404
        ctl["chamando"]["status"] = "encerrada"
        ctl["chamando"] = None
    return jsonify(ok=True)


def achar_chamado(cid):
    return next((c for c in chamados if c["id"] == cid), None)


@app.post("/api/servidor/chamados/<cid>/status")
def mudar_status(cid):
    status = (request.get_json(silent=True) or {}).get("status")
    if status not in STATUS_VALIDOS:
        return jsonify(erro="Status inválido."), 400
    with lock:
        c = achar_chamado(cid)
        if not c:
            return jsonify(erro="Chamado não encontrado."), 404
        c["status"] = status
    return jsonify(ok=True)


@app.post("/api/servidor/chamados/<cid>/resposta")
def responder(cid):
    texto = ((request.get_json(silent=True) or {}).get("texto") or "").strip()[:1000]
    with lock:
        c = achar_chamado(cid)
        if not c:
            return jsonify(erro="Chamado não encontrado."), 404
        c["resposta"] = texto or "Solicitação atendida."
        c["status"] = "respondido"
    return jsonify(ok=True)


if __name__ == "__main__":
    # Uma única thread em segundo plano escuta a fila de eventos
    threading.Thread(target=escutar_eventos, daemon=True).start()
    app.run(host="0.0.0.0", port=5000, threaded=True)
