"""
PRODUCER — API do Balcão de Atendimento.

Papel no sistema distribuído:
  1. Recebe as ações dos alunos (retirar senha, abrir chamado) via HTTP.
  2. PUBLICA uma mensagem no RabbitMQ (exchange "balcao", routing key = setor).
  3. Escuta a fila "eventos", onde o consumer devolve o resultado do
     processamento, e grava o resultado no banco SQLite.
  4. Serve duas páginas separadas: "/" (hub do aluno) e "/servidor"
     (painel do atendente, protegido por senha).

Só o producer acessa o banco; o consumer não tem estado.
"""
import hmac
import json
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta
from functools import wraps

import pika
from flask import Flask, g, jsonify, request, session

RABBIT_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
RABBIT_USER = os.getenv("RABBITMQ_USER", "balcao")
RABBIT_PASS = os.getenv("RABBITMQ_PASS", "balcao123")

DB_PATH = os.getenv("DB_PATH", "/data/balcao.db")
SERVIDOR_SENHA = os.getenv("SERVIDOR_SENHA", "")   # senha do painel do atendente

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
app.secret_key = os.getenv("SECRET_KEY") or os.urandom(32)
app.permanent_session_lifetime = timedelta(hours=8)
app.config.update(SESSION_COOKIE_HTTPONLY=True, SESSION_COOKIE_SAMESITE="Lax")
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
# Banco de dados (SQLite)
# ----------------------------------------------------------------------------
@contextmanager
def banco():
    """Abre uma transação. O Lock garante um acesso por vez dentro deste processo."""
    with lock:
        conn = sqlite3.connect(DB_PATH, timeout=10)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


def iniciar_banco():
    os.makedirs(os.path.dirname(DB_PATH) or ".", exist_ok=True)
    with banco() as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS senhas (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                numero TEXT NOT NULL,
                setor TEXT NOT NULL,
                aluno_id TEXT NOT NULL,
                nome TEXT NOT NULL,
                confirmada INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'aguardando',
                processado_por TEXT,
                criada_em TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS chamados (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                aluno_id TEXT NOT NULL,
                aluno TEXT NOT NULL,
                categoria TEXT NOT NULL,
                assunto TEXT NOT NULL,
                descricao TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'aberto',
                resposta TEXT,
                setor TEXT NOT NULL,
                processado_por TEXT,
                criado_em TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS contadores (
                setor TEXT PRIMARY KEY,
                valor INTEGER NOT NULL DEFAULT 0
            );
        """)
        for setor in SETORES:
            conn.execute("INSERT OR IGNORE INTO contadores (setor, valor) VALUES (?, 0)", (setor,))


def agora():
    return datetime.now().isoformat(timespec="seconds")


def nome_do(aluno_id):
    return "Aluno #" + aluno_id[:4].upper()


def ser_senha(s, aluno_id=None):
    return {
        "id": s["id"], "numero": s["numero"], "setor": s["setor"], "nome": s["nome"],
        "mine": s["aluno_id"] == aluno_id, "confirmada": bool(s["confirmada"]),
        "processado_por": s["processado_por"],
    }


def ser_chamado(c, aluno_id=None):
    return {
        "id": c["id"], "codigo": f"CH-{1000 + c['id']}", "aluno": c["aluno"],
        "categoria": c["categoria"], "assunto": c["assunto"], "desc": c["descricao"],
        "status": c["status"], "resposta": c["resposta"], "setor": c["setor"],
        "processado_por": c["processado_por"], "mine": c["aluno_id"] == aluno_id,
    }


# ----------------------------------------------------------------------------
# Consumo dos eventos devolvidos pelo consumer
# ----------------------------------------------------------------------------
def aplicar_evento(ev):
    with banco() as conn:
        if ev.get("evento") == "senha_confirmada":
            conn.execute("UPDATE senhas SET confirmada = 1, processado_por = ? WHERE id = ?",
                         (ev.get("processado_por"), ev.get("id")))
        elif ev.get("evento") == "chamado_triado":
            # só avança 'aberto' -> 'andamento'; não desfaz o que o atendente já fez
            conn.execute(
                "UPDATE chamados SET processado_por = ?, "
                "status = CASE WHEN status = 'aberto' THEN 'andamento' ELSE status END "
                "WHERE id = ?", (ev.get("processado_por"), ev.get("id")))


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
# Páginas
# ----------------------------------------------------------------------------
@app.get("/")
def pagina_aluno():
    return app.send_static_file("index.html")


@app.get("/servidor")
def pagina_servidor():
    # A página em si é pública, mas todos os dados vêm de /api/servidor/*, que exigem login.
    return app.send_static_file("servidor.html")


# ----------------------------------------------------------------------------
# API do aluno
# ----------------------------------------------------------------------------
def fila_e_chamando(conn):
    fila = conn.execute("SELECT * FROM senhas WHERE confirmada = 1 AND status = 'aguardando' "
                        "ORDER BY id").fetchall()
    chamando = conn.execute("SELECT * FROM senhas WHERE status = 'chamada' "
                            "ORDER BY id DESC LIMIT 1").fetchone()
    pendentes = conn.execute("SELECT COUNT(*) FROM senhas WHERE confirmada = 0 "
                             "AND status = 'aguardando'").fetchone()[0]
    return fila, chamando, pendentes


@app.get("/api/estado")
def estado():
    me = g.aluno_id
    with banco() as conn:
        fila, chamando, pendentes = fila_e_chamando(conn)
        minha = conn.execute("SELECT * FROM senhas WHERE aluno_id = ? AND status IN "
                             "('aguardando','chamada') ORDER BY id DESC LIMIT 1", (me,)).fetchone()
        meus = conn.execute("SELECT * FROM chamados WHERE aluno_id = ? ORDER BY id DESC", (me,)).fetchall()
    return jsonify({
        "queue": [ser_senha(s, me) for s in fila],
        "calling": ser_senha(chamando, me) if chamando else None,
        "myTicket": ser_senha(minha, me) if minha else None,
        "pendentes": pendentes,
        "chamados": [ser_chamado(c, me) for c in meus],   # o aluno só vê os próprios chamados
    })


@app.post("/api/senhas")
def tirar_senha():
    dados = request.get_json(silent=True) or {}
    setor = dados.get("setor")
    if setor not in SETORES:
        return jsonify(erro="Setor inválido."), 400
    with banco() as conn:
        ja = conn.execute("SELECT 1 FROM senhas WHERE aluno_id = ? AND status IN "
                          "('aguardando','chamada')", (g.aluno_id,)).fetchone()
        if ja:
            return jsonify(erro="Você já está na fila."), 409
        conn.execute("UPDATE contadores SET valor = valor + 1 WHERE setor = ?", (setor,))
        valor = conn.execute("SELECT valor FROM contadores WHERE setor = ?", (setor,)).fetchone()[0]
        numero = f"{setor}-{valor:03d}"
        sid = conn.execute(
            "INSERT INTO senhas (numero, setor, aluno_id, nome, criada_em) VALUES (?,?,?,?,?)",
            (numero, setor, g.aluno_id, nome_do(g.aluno_id), agora())).lastrowid
    try:
        publicar(setor, {"tipo": "senha", "id": sid, "numero": numero, "setor": setor})
    except Exception as e:
        with banco() as conn:
            conn.execute("DELETE FROM senhas WHERE id = ?", (sid,))
        print(f"[producer] falha ao publicar: {e}", flush=True)
        return jsonify(erro="Mensageria indisponível. Tente novamente."), 503
    return jsonify(numero=numero), 201


@app.post("/api/senhas/cancelar")
def cancelar_senha():
    """Libera o aluno: encerra a senha ativa dele (aguardando ou chamada)."""
    with banco() as conn:
        n = conn.execute("UPDATE senhas SET status = 'encerrada' WHERE aluno_id = ? "
                         "AND status IN ('aguardando','chamada')", (g.aluno_id,)).rowcount
    if n == 0:
        return jsonify(erro="Você não tem senha ativa."), 404
    return jsonify(ok=True)


@app.post("/api/chamados")
def abrir_chamado():
    dados = request.get_json(silent=True) or {}
    assunto = (dados.get("assunto") or "").strip()[:120]
    if not assunto:
        return jsonify(erro="Preencha o assunto do chamado."), 400
    categoria = dados.get("categoria") if dados.get("categoria") in CATEGORIA_SETOR else "Outro"
    desc = (dados.get("desc") or "").strip()[:1000] or "(sem descrição adicional)"
    setor = CATEGORIA_SETOR[categoria]
    with banco() as conn:
        cid = conn.execute(
            "INSERT INTO chamados (aluno_id, aluno, categoria, assunto, descricao, setor, criado_em) "
            "VALUES (?,?,?,?,?,?,?)",
            (g.aluno_id, nome_do(g.aluno_id), categoria, assunto, desc, setor, agora())).lastrowid
    try:
        publicar(setor, {"tipo": "chamado", "id": cid, "categoria": categoria,
                         "assunto": assunto, "setor": setor})
    except Exception as e:
        with banco() as conn:
            conn.execute("DELETE FROM chamados WHERE id = ?", (cid,))
        print(f"[producer] falha ao publicar: {e}", flush=True)
        return jsonify(erro="Mensageria indisponível. Tente novamente."), 503
    return jsonify(id=cid, codigo=f"CH-{1000 + cid}"), 201


# ----------------------------------------------------------------------------
# API do servidor (atendente) — exige login
# ----------------------------------------------------------------------------
def exige_servidor(f):
    @wraps(f)
    def protegida(*args, **kwargs):
        if not session.get("servidor"):
            return jsonify(erro="Acesso restrito ao servidor."), 401
        return f(*args, **kwargs)
    return protegida


@app.post("/api/servidor/login")
def login():
    senha = (request.get_json(silent=True) or {}).get("senha") or ""
    if not SERVIDOR_SENHA or not hmac.compare_digest(senha.encode(), SERVIDOR_SENHA.encode()):
        time.sleep(1)  # atrasa tentativas de adivinhar a senha
        return jsonify(erro="Senha incorreta."), 403
    session.permanent = True
    session["servidor"] = True
    return jsonify(ok=True)


@app.post("/api/servidor/logout")
def logout():
    session.pop("servidor", None)
    return jsonify(ok=True)


@app.get("/api/servidor/estado")
@exige_servidor
def estado_servidor():
    with banco() as conn:
        fila, chamando, pendentes = fila_e_chamando(conn)
        todos = conn.execute("SELECT * FROM chamados ORDER BY id DESC").fetchall()
    return jsonify({
        "queue": [ser_senha(s) for s in fila],
        "calling": ser_senha(chamando) if chamando else None,
        "pendentes": pendentes,
        "chamados": [ser_chamado(c) for c in todos],
    })


@app.post("/api/servidor/chamar")
@exige_servidor
def chamar_proximo():
    setor = (request.get_json(silent=True) or {}).get("setor")
    if setor not in SETORES:
        return jsonify(erro="Setor inválido."), 400
    with banco() as conn:
        prox = conn.execute("SELECT * FROM senhas WHERE setor = ? AND confirmada = 1 "
                            "AND status = 'aguardando' ORDER BY id LIMIT 1", (setor,)).fetchone()
        if not prox:
            outros = conn.execute("SELECT setor, COUNT(*) AS n FROM senhas WHERE confirmada = 1 "
                                  "AND status = 'aguardando' GROUP BY setor ORDER BY setor").fetchall()
            msg = f"Ninguém aguardando no setor {SETORES[setor]}."
            if outros:
                msg += " Aguardando em: " + ", ".join(f"{r['setor']} ({r['n']})" for r in outros) + "."
            return jsonify(erro=msg), 404
        conn.execute("UPDATE senhas SET status = 'encerrada' WHERE status = 'chamada'")
        conn.execute("UPDATE senhas SET status = 'chamada' WHERE id = ?", (prox["id"],))
    return jsonify(numero=prox["numero"])


@app.post("/api/servidor/encerrar")
@exige_servidor
def encerrar():
    with banco() as conn:
        n = conn.execute("UPDATE senhas SET status = 'encerrada' WHERE status = 'chamada'").rowcount
    if n == 0:
        return jsonify(erro="Nenhum atendimento em andamento."), 404
    return jsonify(ok=True)


@app.post("/api/servidor/chamados/<int:cid>/status")
@exige_servidor
def mudar_status(cid):
    status = (request.get_json(silent=True) or {}).get("status")
    if status not in STATUS_VALIDOS:
        return jsonify(erro="Status inválido."), 400
    with banco() as conn:
        n = conn.execute("UPDATE chamados SET status = ? WHERE id = ?", (status, cid)).rowcount
    if n == 0:
        return jsonify(erro="Chamado não encontrado."), 404
    return jsonify(ok=True)


@app.post("/api/servidor/chamados/<int:cid>/resposta")
@exige_servidor
def responder(cid):
    texto = ((request.get_json(silent=True) or {}).get("texto") or "").strip()[:1000]
    with banco() as conn:
        n = conn.execute("UPDATE chamados SET resposta = ?, status = 'respondido' WHERE id = ?",
                         (texto or "Solicitação atendida.", cid)).rowcount
    if n == 0:
        return jsonify(erro="Chamado não encontrado."), 404
    return jsonify(ok=True)


iniciar_banco()

if __name__ == "__main__":
    if not SERVIDOR_SENHA:
        print("[producer] ATENÇÃO: SERVIDOR_SENHA não definida; o painel do servidor ficará inacessível.", flush=True)
    # Uma única thread em segundo plano escuta a fila de eventos
    threading.Thread(target=escutar_eventos, daemon=True).start()
    app.run(host="0.0.0.0", port=5000, threaded=True)
