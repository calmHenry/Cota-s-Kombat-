# Cota's Kombat — Multiplayer Online

Jogo + servidor WebSocket para partidas reais entre jogadores pela internet (celular e computador).

```
├─ server.js            servidor (HTTP + WebSocket)
├─ package.json         dependência única: ws
├─ render.yaml          configuração pronta para o Render
├─ public/
│  ├─ index.html        o jogo (HTML original + camada online)
│  └─ config.js         endereço do servidor (opcional, ver abaixo)
├─ tests/protocol.test.js   teste automático do servidor (npm test)
└─ .env.example         variáveis opcionais
```

## Rodar no seu computador
```bash
npm install
npm start          # http://localhost:3000
```
Abra `http://localhost:3000` em duas abas (ou em dois aparelhos na mesma rede, usando o IP do PC).
`npm test` sobe o servidor e roda 46 verificações com clientes WebSocket reais.

## Publicar no GitHub + Render
1. Crie um repositório no GitHub e envie **todos estes arquivos** (sem `node_modules`).
2. No [Render](https://render.com): **New + > Web Service** > escolha o repositório.
   - Runtime: **Node** · Build Command: `npm install` · Start Command: `npm start`
   - Health Check Path: `/health`
   - (ou use **New + > Blueprint**: o `render.yaml` já traz tudo preenchido)
3. Quando terminar o deploy, abra `https://SEU-SERVICO.onrender.com` — o jogo já abre conectado ao servidor.
   Mande o link para os amigos.

**Endereço do servidor (configurável)** — ordem de prioridade:
1. `?server=wss://...` na URL do jogo
2. o que foi salvo em **ONLINE > JOGAR COM AMIGO > ⚙ SERVIDOR** (tem botão TESTAR CONEXÃO)
3. `window.COTA_SERVER_URL` (`config.js`; o servidor gera sozinho com o próprio domínio)
4. `SRV_DEFAULT` no começo do bloco "CONFIGURAÇÃO DO SERVIDOR ONLINE" do `index.html`
   (hoje: `wss://cota-s-kombat-server.onrender.com` — nomeie o serviço do Render como
   `cota-s-kombat-server` ou altere esta linha)

Se hospedar só o HTML em outro lugar (GitHub Pages etc.), edite `public/config.js` com o `wss://` do servidor.

## Hospedagem permanente
- O plano **gratuito** do Render adormece após ~15 min sem uso; o primeiro jogador espera até ~1 min
  (o jogo mostra "SERVIDOR ACORDANDO..." e tenta de novo sozinho). Para o servidor **nunca dormir**,
  use o plano **Starter** (troque `plan: free` por `plan: starter` no `render.yaml`).
- O estado das salas fica na memória: ao reiniciar/atualizar o servidor, partidas em andamento terminam.
- Variáveis opcionais (Render > Environment): `ALLOWED_ORIGINS`, `RECONNECT_GRACE_MS`, `PUBLIC_WS_URL`,
  `MAX_CONN_PER_IP` (veja `.env.example`). `/health` = verificação de vida, `/stats` = jogadores/salas online.

## O que o servidor faz
Salas por código · salas públicas listadas · convite por link (`?sala=CODIGO`) · fila Clássico/Ranqueado
(por pontuação)/Treino · Torneio de 4 · papéis anfitrião/convidado com token de sessão · valida quem pode
enviar cada mensagem · repasse em tempo real (inputs do convidado → anfitrião, estado da luta → convidado) ·
resultado, W.O. e eliminação · queda de conexão com 40 s para reconectar · detecção de conexão morta ·
limites de mensagens/conexões por IP.

## Modelo de simulação (importante saber)
O motor de luta do jogo roda no navegador do **anfitrião** da partida; o convidado envia apenas seus comandos e
recebe o estado (posições, vida, energia, rounds, tempo, golpes) ~30x por segundo. O servidor é quem organiza
e arbitra a partida (salas, papéis, quem pode enviar o quê, fim da partida, W.O., reconexão), mas não recalcula a
física. Por isso um anfitrião adulterado poderia trapacear, e **os pontos do ranqueado e as moedas continuam
salvos no aparelho de cada jogador** (como já era no jogo original). Se o anfitrião sair, a partida termina.
Para um modo 100% à prova de trapaça seria preciso portar o motor de luta para o Node (projeto à parte).
