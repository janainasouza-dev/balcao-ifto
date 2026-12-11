# Balcão de Atendimento Virtual — IFTO Campus Colinas

Trabalho final de Sistemas Distribuídos: aplicação distribuída com **Docker** e **RabbitMQ (MOM)**.

## Problema

Hoje o atendimento de estudantes é feito só por e-mail. Se alguém lê uma demanda e esquece de resolver, ela some.
O Balcão transforma cada pedido (senha de atendimento ou chamado) em uma **mensagem** que fica guardada na fila do setor até ser processada.

## Arquitetura

```
 Navegador (hub)
      │  HTTP
      ▼
┌───────────┐  publica   ┌──────────────────────────┐  consome  ┌────────────┐
│ PRODUCER  │ ─────────► │         RabbitMQ         │ ────────► │  CONSUMER  │
│ Flask API │            │ exchange "balcao"(direct)│           │ (1..N)     │
│           │            │  ├─ fila.RA  (Registros) │           │ triagem    │
│           │            │  ├─ fila.MT  (Matrícula) │           └─────┬──────┘
│           │            │  ├─ fila.AE  (Assist.)   │                 │
│           │ ◄───────── │  └─ fila.SEI (Processos) │ ◄───────────────┘
└───────────┘  consome   │  fila "eventos"          │   publica resultado
   banco SQLite          └──────────────────────────┘
```

| Componente | Papel |
|---|---|
| **producer** | API Flask + serve as duas páginas. Recebe senhas/chamados, publica no RabbitMQ (routing key = setor), escuta a fila `eventos` e grava tudo no **SQLite**. |
| **RabbitMQ** | Broker. Exchange `direct` roteia para a fila do setor. Filas duráveis e mensagens persistentes. |
| **consumer** | Sem estado e sem banco. Lê as filas dos setores, "processa" (triagem simulada), publica o resultado em `eventos` e só então dá `ack`. |

Caminho de uma mensagem: aluno → `POST /api/chamados` → exchange `balcao` → `fila.<setor>` → consumer → fila `eventos` → producer grava no SQLite → hub mostra "Em andamento · triado por <container>".

As ações do atendente (chamar próxima senha, responder chamado) operam direto no banco, sobre o que já foi processado.

## Duas páginas separadas

| Página | Quem usa | O que tem |
|---|---|---|
| `http://localhost:5000/` | Aluno | Links de serviços, retirar senha, abrir chamado, acompanhar os **seus** chamados. Tema verde. |
| `http://localhost:5000/servidor` | Atendente | Login por senha, fila por setor, chamar próxima senha, responder chamados de todos. Tema azul, selo "Área restrita". |

Segurança: as rotas `/api/servidor/*` exigem sessão (cookie assinado) criada pelo login. A senha vem da variável `SERVIDOR_SENHA` (padrão no compose: `ifto2026`; troque criando um arquivo `.env` com `SERVIDOR_SENHA=sua-senha`). O aluno só recebe os próprios chamados.

## Banco de dados (SQLite)

Arquivo `/data/balcao.db` dentro do container do producer, guardado no volume Docker `producer_data`. Tabelas: `senhas`, `chamados` e `contadores` (numeração por setor). Os dados sobrevivem a `docker compose down` e `up`. Para zerar tudo (banco e filas): `docker compose down -v`.

## Como executar

Requisitos: Docker e Docker Compose.

```bash
docker compose up --build
```

- Hub do aluno: http://localhost:5000
- Painel do servidor: http://localhost:5000/servidor (senha padrão `ifto2026`)
- Painel do RabbitMQ: http://localhost:15672 (usuário `balcao`, senha `balcao123`)

Vários consumers: `docker compose up --build --scale consumer=2`

## Roteiro de demonstração

1. **Fluxo básico:** abra `/servidor` em uma janela e o hub do aluno em outra (use janela anônima para simular um segundo aluno). No aluno, retire uma senha e abra um chamado. Veja o chamado aparecer no painel, ir de *Aberto* para *Em andamento* e, no terminal, os logs do producer e do consumer.
2. **Painel do RabbitMQ:** aba *Queues*, mostrando `fila.RA`, `fila.MT`, etc. e a fila `eventos`.
3. **Resiliência:** `docker compose stop consumer`, abra 3 chamados (ficam *Aberto* e as mensagens acumulam em *Ready* no painel). `docker compose start consumer` e todos são processados. Nada se perde.
4. **Divisão de trabalho:** `docker compose up -d --scale consumer=2`, abra vários chamados e veja "triado por" com ids de container diferentes.
5. **Atendente:** em `/servidor`, chamar a próxima senha do setor e responder um chamado. O aluno vê a resposta na hora.
6. **Persistência:** `docker compose restart producer` e mostre que senhas e chamados continuam lá (estão no SQLite).

## Detalhes técnicos para explicar

- **Exchange direct:** a routing key é o setor, então cada mensagem vai só para a fila do setor certo.
- **Fila durável + `delivery_mode=2`:** a fila e as mensagens sobrevivem a um restart do RabbitMQ.
- **`ack` manual:** o consumer confirma só depois de concluir. Se cair no meio, a mensagem volta para a fila.
- **`prefetch_count=1`:** cada consumer pega uma mensagem por vez, o que divide bem o trabalho.
- **Desacoplamento:** o producer funciona mesmo com o consumer parado.
- **Docker:** 3 serviços no `docker-compose.yml`; o `healthcheck` do RabbitMQ garante que producer e consumer só subam quando o broker estiver pronto; os containers se comunicam pelo nome do serviço (`rabbitmq`) na rede do Compose.
- **Identificação do aluno:** cookie gerado pelo servidor (sem `localStorage`). O atendente é identificado por sessão após o login.
- **Só o producer acessa o banco:** o consumer não tem estado, o que permite subir quantos consumers quiser sem conflito de escrita no SQLite.
- **Limitações assumidas:** um único producer (o SQLite é de arquivo único), senha única compartilhada para todos os atendentes e sem HTTPS. Melhorias possíveis: banco cliente-servidor (PostgreSQL), login individual via SUAP, HTTPS.

## Uso de IA

Usamos o claude maior aprendizado foi o desacoplamento na prática.
