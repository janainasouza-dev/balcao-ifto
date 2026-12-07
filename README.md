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
   estado em memória     └──────────────────────────┘
```

| Componente | Papel |
|---|---|
| **producer** | API Flask + serve o hub. Recebe senhas/chamados, publica no RabbitMQ (routing key = setor) e escuta a fila `eventos` para atualizar o estado. |
| **RabbitMQ** | Broker. Exchange `direct` roteia para a fila do setor. Filas duráveis e mensagens persistentes. |
| **consumer** | Lê as filas dos setores, "processa" (triagem simulada), publica o resultado em `eventos` e só então dá `ack`. |

Caminho de uma mensagem: aluno → `POST /api/chamados` → exchange `balcao` → `fila.<setor>` → consumer → fila `eventos` → producer atualiza o estado → hub mostra "Em andamento · triado por <container>".

As ações do atendente (chamar próxima senha, responder chamado) operam direto no estado já processado.

## Como executar

Requisitos: Docker e Docker Compose.

```bash
docker compose up --build
```

- Hub: http://localhost:5000
- Painel do RabbitMQ: http://localhost:15672 (usuário `balcao`, senha `balcao123`)

Vários consumers: `docker compose up --build --scale consumer=2`

## Roteiro de demonstração

1. **Fluxo básico:** em "Sou aluno" → Balcão, retire uma senha e abra um chamado. Veja o chamado ir de *Aberto* para *Em andamento* e, no terminal, os logs do producer e do consumer.
2. **Painel do RabbitMQ:** aba *Queues*, mostrando `fila.RA`, `fila.MT`, etc. e a fila `eventos`.
3. **Resiliência:** `docker compose stop consumer`, abra 3 chamados (ficam *Aberto* e as mensagens acumulam em *Ready* no painel). `docker compose start consumer` e todos são processados. Nada se perde.
4. **Divisão de trabalho:** `docker compose up -d --scale consumer=2`, abra vários chamados e veja "triado por" com ids de container diferentes.
5. **Atendente:** "Sou servidor" → chamar próxima senha, responder chamado.

## Detalhes técnicos para explicar

- **Exchange direct:** a routing key é o setor, então cada mensagem vai só para a fila do setor certo.
- **Fila durável + `delivery_mode=2`:** a fila e as mensagens sobrevivem a um restart do RabbitMQ.
- **`ack` manual:** o consumer confirma só depois de concluir. Se cair no meio, a mensagem volta para a fila.
- **`prefetch_count=1`:** cada consumer pega uma mensagem por vez, o que divide bem o trabalho.
- **Desacoplamento:** o producer funciona mesmo com o consumer parado.
- **Docker:** 3 serviços no `docker-compose.yml`; o `healthcheck` do RabbitMQ garante que producer e consumer só subam quando o broker estiver pronto; os containers se comunicam pelo nome do serviço (`rabbitmq`) na rede do Compose.
- **Identificação do aluno:** cookie gerado pelo servidor (sem `localStorage`).
- **Limitações assumidas:** estado em memória (reiniciar o producer zera o hub) e um único producer. Melhorias possíveis: banco de dados, mais de um producer, autenticação via SUAP.

## Uso de IA

Preencham aqui como a IA foi usada, dificuldades e ajustes (isto é pedido na apresentação).
