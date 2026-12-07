# Sprint E2-04 — Manutenção da Replicação, Manifesto e Recuperação

O líder Discord recebe registos, sela-os em chunks cifrados e coloca-os em R
réplicas por um hub pub/sub WebSocket (E2-02, E2-03). Neste sprint o sistema
passa a **manter** as R cópias ao longo do tempo e a **recuperar** os dados a
partir das réplicas:

- **Reconciliador** (`Reconciler`): repõe cópias perdidas, remove excesso,
  faz desafios de posse e publica um manifesto (catálogo cifrado e versionado).
- **Recuperação parcial** (`/recuperar <de> <ate>`): lê um intervalo de LSN só
  a partir das réplicas.
- **Recuperação total** (`Recovery.recuperarTudo`): um líder novo, só com
  `master.key` e `replicas.txt`, reconstrói `catalogo.txt` e `registos.log`.
- **`ArquivoCheck`**: análise *offline* das pastas do líder e das réplicas.

As réplicas guardam apenas texto cifrado e nunca decifram nada (chunks e
manifestos). A integridade é verificada pelo hash
(`chunkId = SHA-256(texto cifrado)`) e a autenticidade pela tag GCM, que só o
líder consegue verificar.

## Índice

1. [Arranque](#1-arranque)
2. [Estrutura do código](#2-estrutura-do-código)
3. [Protocolo](#3-protocolo)
4. [Parâmetros](#4-parâmetros)
5. [Ficheiros e formatos](#5-ficheiros-e-formatos)
6. [Reconciliador](#6-reconciliador)
7. [Recuperação](#7-recuperação)
8. [Janela de durabilidade](#8-janela-de-durabilidade)
9. [Concorrência](#9-concorrência)
10. [Falhas injetadas](#10-falhas-injetadas)
11. [ArquivoCheck](#11-arquivocheck)
12. [Experiências](#12-experiências)
13. [Resultados (tabelas)](#13-resultados)
14. [Questões de reflexão](#14-questões-de-reflexão)
15. [Testes](#15-testes)

---

## 1. Arranque

### Discord

- Bot com o intent privilegiado **Message Content** ativo no Developer Portal.
  O líder pede `GatewayIntent.MESSAGE_CONTENT` ao JDA; sem ele as mensagens
  de `#arquivo` chegam vazias.
- Scopes `bot` e `applications.commands`. Permissões: *View Channels*,
  *Send Messages*, *Read Message History*, *Use Slash Commands* e
  **Attach Files** (o `/recuperar` envia os registos em anexo quando não cabem
  numa mensagem).
- Canal `#arquivo` e papel `admin-arquivo`.

O token e o ID do servidor ficam em variáveis de ambiente (nunca no repositório):

```bash
export DISCORD_TOKEN="token-local-do-bot"
export DISCORD_GUILD_ID="id-do-servidor"
```

### Compilar e arrancar

Para os ensaios com `kill -9`, `kill -STOP` e `kill -CONT`, o PID tem de ser o
da JVM e não o do cliente Gradle. Por isso há scripts que usam as distribuições
instaladas (`installDist`, que fazem `exec java`):

```bash
./gradlew test                    # testes (inclui a simulação do E2-04)
scripts/instalar.sh               # build/install/... do líder e da réplica

scripts/lider.sh                  # líder em exec/lider (hub em ws://localhost:8765)
# No Discord: /replica-token  → token de uso único (10 min)
scripts/replica.sh A 8388608 <tokenA>     # 1.º arranque com token
scripts/replica.sh B 2097152 <tokenB>
scripts/replica.sh C 4194304 <tokenC>
scripts/replica.sh D 6291456 <tokenD>
scripts/replica.sh A 8388608              # arranques seguintes, sem token
```

As propriedades `-Dtpf.*` passam por `TPF_OPTS`, por exemplo
`TPF_OPTS="-Dtpf.alfa=2" scripts/lider.sh`. Também se pode usar
`./gradlew run` e `./gradlew runReplica --args="A ws://localhost:8765 8388608 <token>"`
como no E2-03; o Gradle passa as propriedades `-Dtpf.*` para o processo.

> O zip do E2-03 não incluía `gradle/wrapper/gradle-wrapper.jar`. Se o
> `./gradlew` falhar, gerem-no com `gradle wrapper` ou usem o Gradle do IDE.

Todas as réplicas correm em `exec/replicas/` (pastas `dados-<id>/` e ficheiros
`eventos-<id>.txt`), e o líder em `exec/lider/`.

## 2. Estrutura do código

| Classe | Projeto | Papel |
|---|---|---|
| `LeaderBot` | líder | Adaptador Discord (JDA): comandos e `#arquivo`. |
| `Lider` | líder | Núcleo do líder, sem Discord: registo, selagem, ligação de todas as peças. |
| `Wire` | líder | Constantes, R dinâmico, falhas injetadas e mensagens (`encode`/`decode`). |
| `RegistoStore`, `Registo`, `Chunk`, `ChunkCrypto`, `Sealed` | líder | Escrita local e cifra (E2-02). |
| `PubSubHub`, `ReplicaRegistry`, `HeartbeatMonitor`, `Placement` | líder | Hub, estado das réplicas, colocação (E2-03). |
| `ReplicationCoordinator` | líder | STORE/ACK da colocação inicial **e das reparações**. |
| `Catalog` | líder | Catálogo, manifesto (`paraManifesto`/`deManifesto`) e métodos do reconciliador. |
| `Despacho` | líder | Encaminha as mensagens de `tpf-lider`; valida o campo `<replica>`. |
| `Pedidos` | líder | Associa respostas (DATA, POSSE, INVENTARIO) ao `<pedido>`. |
| `Reconciler` | líder | Ronda periódica: reparar, remover excesso, POSSE?, manifesto. |
| `Recovery` | líder | `/recuperar` e `recuperarTudo()`. |
| `Desafios`, `VersaoManifesto` | líder | `desafios.txt` e `manifesto-versao.txt`. |
| `ArquivoCheck` | líder | Ferramenta de análise. |
| `ReplicaService` | `tpf-replica` | Réplica: STORE, FETCH, DELETE, MANIFESTO, INVENTARIO?, POSSE?. |

O `Lider` recebe o hub através da interface `Lider.Transporte` (implementada
pelo `PubSubHub`). Isso permite que os testes corram o líder e as réplicas
verdadeiros ligados por um hub em memória (`Cluster`, nos testes).

## 3. Protocolo

Mensagens de texto, campos separados por `;`, bytes em Base64. Todas as
mensagens do E2-04 têm `encode()` e `decode(String)` em `Wire`.

| Tópico | Quem publica | Quem subscreve | Uso |
|---|---|---|---|
| `tpf-r-<id>` | líder | só a réplica `<id>` | STORE, FETCH, DELETE, MANIFESTO, POSSE?, INVENTARIO?/MANIFESTO? dirigidos |
| `tpf-ctl` | líder | todas as réplicas | difusão de MANIFESTO? e INVENTARIO? (recuperação total) |
| `tpf-lider` | réplicas | líder (em processo) | HB, ACK, INVENTARIO, DATA, MANIFESTO, POSSE |

Autenticação (E2-03, sem alterações):

```text
Réplica -> hub: OLA;<id>;<chavePublicaB64>;<token>   (1.º registo)
Réplica -> hub: OLA;<id>                            (ligações seguintes)
Hub -> réplica: DESAFIO;<nonceB64>
Réplica -> hub: PROVA;<id>;<assinatura Ed25519 de "tpf-registo|<id>|<nonceB64>">
Hub -> réplica: AUTENTICADA;<id>
Réplica -> hub: SUB;tpf-r-<id>   e   SUB;tpf-ctl
```

Mensagens de dados (dentro de `PUB;<tópico>;...`):

```text
líder → tpf-r-<id>   STORE;<chunkId>;<hdrB64>;<binB64>
réplica → tpf-lider  ACK;<replica>;<chunkId>;<sha256>
réplica → tpf-lider  HB;<replica>;<usados>;<quota>;<versaoManifesto>
réplica → tpf-lider  INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...
líder → tpf-r-<id>   FETCH;<pedido>;<chunkId>
réplica → tpf-lider  DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
líder → tpf-r-<id>   DELETE;<chunkId>
líder → tpf-r-<id>   MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>
réplica → tpf-lider  MANIFESTO;<versao>;...   (resposta a MANIFESTO?, igual ao guardado)
líder → tpf-ctl      MANIFESTO?;<pedido>
líder → tpf-*        INVENTARIO?;<pedido>
líder → tpf-r-<id>   POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>
réplica → tpf-lider  POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>
```

- `<pedido>` é gerado pelo líder (`Pedidos`): um prefixo aleatório por arranque
  mais um contador, por exemplo `p3fa21c-17`. As respostas sem pedido
  pendente, que chegam atrasadas ou de uma réplica a quem não se perguntou,
  são descartadas (evento `RESPOSTA-DESCARTADA`). O INVENTARIO enviado
  espontaneamente após cada ligação usa o pedido `0`.
- O hub entrega cada mensagem com o id autenticado da ligação. O `Despacho`
  só aceita HB, INVENTARIO, DATA e POSSE cujo campo `<replica>` coincide com
  esse id (senão regista `ERRO ... com id divergente`). O ACK é validado pelo
  `ReplicationCoordinator`, que regista `ACK-REJEITADO` como no E2-03.
- Em `tpf-ctl` a réplica só aceita `MANIFESTO?` e `INVENTARIO?`; os pedidos que
  alteram dados só são aceites no tópico próprio.
- A réplica não responde a FETCH ou POSSE? de um chunk que não tem. O líder
  passa à réplica seguinte ao fim de `ACK_TIMEOUT_MS`.

## 4. Parâmetros

Todos configuráveis com `-Dtpf.*`.

| Propriedade | Constante | Valor |
|---|---|---:|
| `tpf.chunkMaxBytes` / `tpf.padBytes` / `tpf.selagemMs` | `CHUNK_MAX_BYTES` / `PAD_BYTES` / `SELAGEM_MS` | 65536 / 4096 / 5000 |
| `tpf.porto` | `PORTO` | 8765 |
| `tpf.periodoHbMs` / `tpf.suspeitaMs` / `tpf.mortaMs` | `PERIODO_HB_MS` / `SUSPEITA_MS` / `MORTA_MS` | 2000 / 6000 / 10000 |
| `tpf.tokenValidadeMs` | `TOKEN_VALIDADE_MS` | 600000 |
| `tpf.R` / `tpf.W_MIN` | `R` (inicial) / `W_MIN` | 3 / 2 |
| `tpf.ackTimeoutMs` / `tpf.maxRondas` | `ACK_TIMEOUT_MS` / `MAX_RONDAS` | 4000 / 3 |
| `tpf.margemBytes` / `tpf.alfa` | `MARGEM_BYTES` / `ALFA` | 65536 / 1.0 |
| `tpf.backoffMinMs` / `tpf.backoffMaxMs` | `BACKOFF_*` | 1000 / 30000 |
| `tpf.reconciliacao` | `RECONCILIACAO_MS` | 5000 |
| `tpf.manifesto` | `MANIFESTO_MS` | **30000** |
| `tpf.esperaManifesto` | `ESPERA_MANIFESTO_MS` | 10000 |
| `tpf.reparacoes` | `REPARACOES_POR_RONDA` | 20 |
| — | `DESAFIOS_POR_CHUNK` / `DESAFIO_BYTES` | 8 / 1024 |
| `tpf.falha` | falhas injetadas (secção 10) | — |

**Porque `MANIFESTO_MS = 30 s`.** O manifesto é publicado em qualquer ronda
(a cada 5 s) em que o catálogo tenha mudado, por isso a frescura depois de uma
alteração não depende de `MANIFESTO_MS`. O período só serve de rede de
segurança: uma réplica que perdeu uma versão (estava SUSPEITA, por exemplo)
recebe-a no próximo envio periódico. Além disso, o líder reenvia o último
manifesto a qualquer réplica VIVA cujo HB anuncie uma versão inferior. Com 30 s
(6 rondas), um sistema parado não gasta uma versão nova e N mensagens de
manifesto a cada 5 s, e a perda máxima de frescura sem alterações é nula,
porque nada mudou.

`R` em execução (`Wire.r()`) muda com `/config r <n>`; o valor de `-Dtpf.R` é
apenas o inicial e não é persistido. O número de ACK para DURAVEL é
`Wire.ackNecessarios() = max(W_MIN, ⌊R/2⌋+1)`. O `/config r` recusa
`n < W_MIN`, porque nesse caso nenhum chunk poderia ficar DURAVEL.

## 5. Ficheiros e formatos

### Líder (`exec/lider/`)

| Ficheiro | Conteúdo |
|---|---|
| `master.key` | 32 bytes, só leitura para o dono. |
| `registos.log` | `lsn;instante;autor;canal;textoBase64` com fsync (E2-02). |
| `selados/<chunkId>.bin` e `.hdr` | Chunk cifrado e `keyVersion;saltB64;nonceB64`. |
| `catalogo.txt` | `chunkId;lsnDe;lsnAte;tamanho;replicas;estado` (E2-03), escrita atómica. |
| `replicas.txt` | `id;chavePublicaB64` (E2-03). |
| `desafios.txt` | `chunkId;inicio;comprimento;nonce;esperado`: desafios ainda por usar. |
| `manifesto-versao.txt` | Última versão de manifesto usada (inteiro, escrita atómica). |
| `eventos-lider.txt` | `instante;EVENTO;detalhe`. |

### Formato do manifesto (`Catalog.paraManifesto`)

Texto UTF-8, completado com bytes `0` até um múltiplo de `PAD_BYTES`, e depois
cifrado com `ChunkCrypto.seal` (mesmo HKDF, AES-256-GCM e aad dos chunks). O
`chunkId` do manifesto é o SHA-256 do texto cifrado.

```text
TPF-MANIFESTO-v1
versao;<n>
entradas;<k>
<chunkId>;<lsnDe>;<lsnAte>;<tamanho>;<replicas>;<estado>    (k linhas, como catalogo.txt)
```

A **versão vai também dentro do texto cifrado**. Na recuperação total, um
manifesto só é aceite se a versão cifrada for igual à do campo em claro. Sem
isto, uma réplica podia reapresentar um manifesto antigo, mas autêntico, com
`versao` = 999 e ganhar a escolha "da versão mais alta"
(teste `recuperacaoTotalIgnoraManifestoAntigoEVersaoForjada`).

### Réplica (`exec/replicas/dados-<id>/`)

| Ficheiro | Conteúdo |
|---|---|
| `chunks/<chunkId>.bin`, `.hdr` | Bytes cifrados e cabeçalho, escrita atómica. |
| `manifesto.bin` | A mensagem `MANIFESTO;...` (cifrada) da versão mais alta recebida, escrita atómica. |
| `quota.txt` | Quota em bytes, para o ArquivoCheck. |
| `chave-privada.pk8`, `chave-publica.x509`, `registada` | Identidade Ed25519 (E2-03). |

### Eventos do líder (E2-04)

`SUBREPLICADO;<chunk>;<n>/<R>` · `COPIA-PERDIDA;<chunk>;<replica>` (cópia em
réplica MORTA retirada do catálogo) · `REPARACAO;<chunk>;<origem>;<destino>`
(origem `lider` = `selados/`, ou o id da réplica do FETCH) · `EXCESSO;<chunk>;<n>/<R>` ·
`REMOVIDO;<chunk>;<replica>` · `POSSE_OK|POSSE_FALHOU|POSSE_INCONCLUSIVO;<chunk>;<replica>[;motivo]` ·
`COPIA-INVALIDA;<chunk>;<replica>` · `INTEGRIDADE;<chunk>;<replica>` ·
`MANIFESTO;<versao>` · `REGRESSO;<replica>` · `COPIA-INVENTARIO;<chunk>;<replica>` ·
`INVENTARIO-FALTA;<chunk>;<replica>` · `DESCONHECIDO;<chunk>;<replica>` ·
`CONFIG;r;<antigo>;<novo>` · recuperação total: `RECUPERACAO-INICIO`,
`MANIFESTO-IGNORADO;<replica>;v<n>;<motivo>`, `MANIFESTO-ESCOLHIDO;<replica>;v<n>;<k> chunks`,
`ADOTADO;<chunk>;<lsnDe>;<lsnAte>;<copias>`, `RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>`.
Os eventos do E2-03 passaram a ter o tipo no 2.º campo (ex.: `...;ACK;<chunk> <replica>`).

## 6. Reconciliador

`Reconciler.ronda()` corre a cada `RECONCILIACAO_MS` na thread
`tpf-reconciliador` (`scheduleWithFixedDelay`, por isso as rondas nunca se
sobrepõem). Por ordem:

1. **`repararSubreplicados()`**. Para cada chunk conta as cópias em réplicas
   não MORTA (VIVA e SUSPEITA; `ReplicaRegistry.contaComoCopia`). Se houver
   menos de R, regista `SUBREPLICADO` (uma vez por episódio) e põe o chunk numa
   fila de prioridade com menos cópias primeiro. Repara no máximo
   `REPARACOES_POR_RONDA` chunks:
   - as cópias em réplicas MORTA ou removidas saem do catálogo
     (`COPIA-PERDIDA`); se a réplica regressar, o INVENTARIO volta a
     acrescentá-las e o excesso é removido, como na Figura 4;
   - o destino vem de `reserveAndChoose`, excluindo as réplicas que já têm o
     chunk e as que têm STORE pendente;
   - os bytes vêm de `selados/`. Se lá não estiverem, são pedidos com FETCH a
     uma réplica VIVA (a mais rápida primeiro) e verificados antes de serem
     reenviados: primeiro o hash, depois a tag GCM, que autentica também o
     salt, o nonce e a versão do cabeçalho. Bytes inválidos dão `INTEGRIDADE`
     e a fonte seguinte é tentada;
   - o STORE sai pelo `ReplicationCoordinator.enviarReparacao`, e o ACK
     segue o mesmo caminho e as mesmas validações do E2-03;
   - os chunks com colocação inicial ou reparação em curso são saltados.
2. **`removerExcesso()`**. Com mais de R cópias (não MORTA), regista `EXCESSO`
   e envia DELETE às réplicas com **menos espaço livre** até restarem R
   (`REMOVIDO`).
3. **`desafiarPosse()`**. Envia um POSSE? por ronda, a um chunk e a uma réplica
   VIVA escolhidos ao acaso, com um desafio por usar de `desafios.txt`. Resposta
   errada → `POSSE_FALHOU`, a cópia sai do catálogo, é enviado DELETE à réplica,
   e a reparação acontece na ronda seguinte. Sem resposta em `ACK_TIMEOUT_MS`:
   - se a réplica continua VIVA → `POSSE_FALHOU` (responde a HB mas não prova
     que tem os bytes);
   - se entretanto ficou SUSPEITA/MORTA → `POSSE_INCONCLUSIVO` e nada é retirado.
     A falta de resposta é aqui um problema de vivacidade, que é dos
     heartbeats; caso contrário um `kill -STOP` curto provocaria reparações,
     contra o critério "uma réplica SUSPEITA não provoca reparações".
4. **`publicarManifesto()`**. Se o catálogo mudou desde o último manifesto (ou
   passaram `MANIFESTO_MS`), serializa, cifra, incrementa e persiste a versão,
   envia MANIFESTO às réplicas VIVA e regista `MANIFESTO;<versao>`. Às réplicas
   VIVA que anunciam no HB uma versão anterior, reenvia o último.

**`onInventario(replica, chunkIds)`** é chamado em cada INVENTARIO,
sincronamente na thread do hub, para que o inventário seja comparado com o
catálogo tal como estava quando a réplica o enviou. O método:
- acrescenta as cópias de chunks conhecidos (`COPIA-INVENTARIO`);
- retira as cópias que o catálogo atribui à réplica mas que ela já não tem
  (`INVENTARIO-FALTA`; deteta ficheiros apagados, ensaio 11(f));
- envia DELETE dos chunks desconhecidos (`DESCONHECIDO`);
- regista `REGRESSO` se a réplica estava MORTA.

Antes de o reconciliador ser ativado (arranque e recuperação total), os
inventários ficam guardados e nada é apagado, porque com o catálogo ainda vazio
todos os chunks pareceriam desconhecidos.

## 7. Recuperação

### Parcial — `/recuperar <de> <ate>`

`Recovery.recuperarDetalhado`: `catalog.chunksEntre(de, ate)` e, para cada chunk,
`pedirChunk`:
- réplicas não MORTA que têm o chunk, ordenadas pelo tempo de resposta do
  `HeartbeatMonitor`: média exponencial do atraso dos HB face ao período e
  das latências medidas de DATA/POSSE;
- FETCH à primeira e espera por DATA até `ACK_TIMEOUT_MS`;
- **SHA-256(dados) = chunkId antes de decifrar**, e só depois
  `ChunkCrypto.open` (versão de chave, aad, tag);
- falha de hash ou de tag → `INTEGRIDADE` e réplica seguinte, e a cópia é
  retirada e reposta pelo reconciliador; sem resposta → réplica seguinte, sem
  INTEGRIDADE.

Depois desserializa, filtra o intervalo e ordena por LSN. Não lê `selados/` nem
`registos.log` (o teste apaga `selados/` antes de chamar). A resposta no
Discord indica as réplicas usadas, as falhas de integridade e os LSN em falta
(sem cópia válida, ou ainda não selados ou duráveis). Se não couber numa
mensagem, os registos vão em anexo.

### Total — `recuperarTudo()`

Corre no arranque quando `master.key` existe e `catalogo.txt` não.

1. Espera até `ESPERA_MANIFESTO_MS` que as réplicas de `replicas.txt` voltem
   a autenticar-se.
2. Publica `MANIFESTO?` em `tpf-ctl` e recolhe respostas durante
   `ESPERA_MANIFESTO_MS`. Uma réplica que subscreva a meio da janela recebe o
   pedido no seu tópico.
3. Ordena por versão decrescente e aceita a **primeira que autentica**: hash,
   depois GCM, depois a versão cifrada igual à versão em claro. As restantes
   ficam em `MANIFESTO-IGNORADO` com o motivo (`antigo`, `hash`,
   `não autentica`, `versão em claro diferente da cifrada`).
4. `catalog.deManifesto(...)` e `versao.garantirAcimaDe(v)`, para que os
   manifestos novos tenham versão maior e não sejam rejeitados pelas réplicas.
5. `INVENTARIO?` (difusão) e aplicação de cada inventário, incluindo os
   espontâneos guardados.
6. **Chunks posteriores ao manifesto.** Um chunk que aparece nos inventários
   mas não no manifesto é pedido e aberto com a master key. Se autenticar, é
   genuíno (só o líder cifra) e é **adotado** (`ADOTADO`), com o intervalo de
   LSN lido do próprio chunk. Isto evita perder chunks DURAVEL que ainda não
   estavam num manifesto publicado. Os que não autenticam são apagados depois
   (`DESCONHECIDO`).
7. Obtém todos os chunks com `pedirChunk`, regenera os desafios de posse
   (`desafios.txt` também se perdeu), reescreve `registos.log` (fsync +
   ATOMIC_MOVE) e `catalogo.txt` de forma atómica, retoma no LSN seguinte ao
   maior conhecido e regista `RECUPERADO;<lsnDe>;<lsnAte>;<n>`.

Se nenhum manifesto autenticar, regista `ERRO` e não toca no `registos.log`.

## 8. Janela de durabilidade

Um registo confirmado ao utilizador (fsync no `registos.log`) só sobrevive à
perda do disco do líder depois de estar num chunk selado com cópia numa réplica.
Em cada momento podem perder-se:

| Fase | Duração máxima | Registos em risco |
|---|---|---|
| chunk aberto | `SELAGEM_MS` + 1 s (verificação de selagem a cada segundo) ≈ 6 s | taxa × tempo desde o 1.º registo do chunk |
| selado, sem nenhum ACK | `ACK_TIMEOUT_MS` = 4 s por ronda (na prática, milissegundos) | o chunk inteiro |
| selado, com ≥ 1 ACK mas sem DURAVEL | — | **recuperado** (adotado na recuperação total) |

Janela total ≈ `SELAGEM_MS + ACK_TIMEOUT_MS` ≈ 9–10 s. Com `/rajada 300 100`
(10 registos/s) no ensaio 11(e), o pior caso é ≈ 10 reg/s × 10 s ≈ 100
registos. O caso típico é o chunk aberto: em média ≈ 10 × 2,5 s ≈ 25, e no
máximo ≈ 50–60. O `ArquivoCheck` separa "nunca selados" de "selados sem
DURAVEL".

## 9. Concorrência

Fontes de threads: eventos JDA; threads do hub (uma por ligação, mensagens
de cada ligação por ordem); `tpf-selagem`; `tpf-heartbeat-monitor`;
`tpf-replication-timeouts` (ACK_TIMEOUT); `tpf-reconciliador`; tarefas de
`/rajada` e `/recuperar`; a thread de arranque (recuperação total).

| Estrutura partilhada | Quem a usa | Sincronização |
|---|---|---|
| chunk aberto, `RegistoStore` (LSN) | JDA, rajada, selagem | `synchronized` em `Lider.registar/selarChunk`; `RegistoStore` sincronizado |
| `Catalog` | coordenador, reconciliador, recuperação, `/estado` | todos os métodos `synchronized`; cada alteração (memória + ficheiro atómico) é uma secção crítica; quem lê recebe entradas imutáveis |
| `ReplicaRegistry` | hub (HB), monitor, coordenador, reconciliador | `synchronized`; `reserveAndChoose` escolhe e reserva na mesma secção |
| progresso de STORE/ACK (`ReplicationCoordinator`) | hub (ACK), timeouts, selagem, reconciliador | monitor do coordenador |
| `Desafios`, `VersaoManifesto` | selagem, reconciliador, recuperação | `synchronized` |
| `Pedidos` (respostas pendentes) | hub (entrega), quem espera | `ConcurrentHashMap` + `CompletableFuture`, sem locks |
| estado interno do `Reconciler` | só a thread do reconciliador | as continuações de FETCH/POSSE correm na mesma thread (`whenCompleteAsync(..., executor)`) |

**Como o reconciliador não lê o catálogo a meio de um ACK.** Processar um ACK
são três passos: `catalog.confirmar`, `registry.confirmarReserva` e a
atualização do progresso. Os três correm dentro do monitor do
`ReplicationCoordinator`. O reconciliador toma todas as decisões (ler catálogo
e registo, retirar cópias, reservar destinos, remover excesso, aplicar
inventários) dentro de `coordinator.atomicamente(...)`, ou seja, com o mesmo
monitor. Por isso vê sempre o estado de antes ou o de depois de cada ACK. Além
disso, salta os chunks com STORE pendente (`emCurso`). A parte lenta (FETCH,
POSSE) é assíncrona e fica fora do monitor. A ordem de locks é sempre
coordenador → catálogo → registo; o catálogo e o registo nunca chamam código
externo com o lock.

Na réplica, o `java.net.http.WebSocket` não aceita dois `sendText` em
simultâneo. Como o HB (temporizador) e as respostas (listener) podem enviar ao
mesmo tempo, os envios são encadeados (`ReplicaService.send`).

## 10. Falhas injetadas

Ativam-se por processo com `-Dtpf.falha=<n>`, ou várias com `-Dtpf.falha=1,6`:
`TPF_OPTS="-Dtpf.falha=4" scripts/lider.sh`. Para as falhas da réplica, só no
processo dessa réplica: `TPF_OPTS="-Dtpf.falha=3" scripts/replica.sh B ...`.

| # | Onde | O que faz | Efeito observado na simulação |
|---|---|---|---|
| 1 | líder, `ReplicaRegistry.reserveAndChoose` | escolhe sem reservar | com rajadas e quotas apertadas, vários chunks em voo escolhem a mesma réplica: `QUOTA` na réplica, rondas extra; o ArquivoCheck mostra QUOTA recusados e ocupação perto ou acima da quota |
| 2 | líder, `ChunkCrypto.seal` | `chunkId = SHA-256(texto em claro)` | as réplicas recusam todos os STORE (hash ≠ chunkId); nenhum chunk fica DURAVEL; SUBREPLICADO e REPARACAO em ciclo; o próprio `open` do líder falha |
| 3 | réplica, `handleStore` | ACK antes de gravar e `halt` logo a seguir | o líder conta uma cópia que não existe (houve um chunk DURAVEL com 0 ficheiros); deteção por `INVENTARIO-FALTA` no regresso ou `POSSE_FALHOU`/`INTEGRIDADE` |
| 4 | líder, `contaComoCopia` | só VIVA contam | `kill -STOP` de 10 s → REPARACAO durante a suspensão e EXCESSO/REMOVIDO no `kill -CONT` (teste `replicaSuspeitaNaoProvocaReparacao`) |
| 5 | líder, `recuperarTudo` | aceita o primeiro manifesto que autentica | com um manifesto antigo numa réplica pode escolher a versão antiga; a versão do líder fica abaixo da das outras réplicas, que rejeitam os manifestos seguintes até a ultrapassar |
| 6 | líder, `ChunkCrypto.seal` | nonce = 0 em todos os chunks | **sem efeito na confidencialidade**: cada chunk tem salt aleatório e portanto DEK própria (HKDF), por isso o par (chave, nonce) nunca se repete; o ArquivoCheck mostra "Nonces repetidos" > 0. Seria catastrófico com salt fixo (mesma chave e nonce: o XOR de dois textos cifrados revela o XOR dos textos em claro e a tag GCM pode ser forjada) |

## 11. ArquivoCheck

```bash
scripts/arquivocheck.sh exec/falhas.txt --ref exec/lider-ref --r 3
# ou: ./gradlew arquivoCheck --args="exec/lider exec/replicas exec/falhas.txt --ref exec/lider-ref"
```

- `pastaReplica`: uma pasta `dados-<id>` ou uma pasta com várias (`exec/replicas`).
- `falhas.txt`: `<replica>;<instante>` por linha (ISO-8601 como nos eventos, ou epoch ms).
- `--ref`: cópia da pasta do líder antes de a apagar (`scripts/apagar-lider.sh`
  cria-a em `exec/lider-ref`). Dá os LSN de referência e os eventos anteriores
  à falha.

Secções: **Durabilidade** (LSN da referência em falta no `registos.log` final:
nunca selados / selados sem DURAVEL / duráveis perdidos) · **Replicação final**
(por chunk: catálogo vs ficheiros reais válidos, contagens <R, =R, >R, órfãos)
· **Ocupação** (usados, quota, %, desvio-padrão, QUOTA recusados) ·
**Reparações** (com `falhas.txt`: MORTA, 1.ª REPARACAO, último ACK, chunks
reparados, excesso removido) · **Zero-knowledge** (janelas de 9 bytes de cada
texto do `registos.log` e da `master.key` procuradas em todos os ficheiros das
réplicas) · **Integridade** (INTEGRIDADE, POSSE_*, INVENTARIO-FALTA por réplica
e nonces repetidos).

Exemplo (teste `ArquivoCheckTest`: 4 réplicas, A falha, líder apagado):

```text
--- 1. Durabilidade ---
Referência (.../lider-ref/registos.log): 95 registos; registos.log final: 90
LSN em falta: 5
  nunca selados (chunk aberto): 5 [90-94]
  selados sem DURAVEL:          0
  DURÁVEIS PERDIDOS:            0
--- 2. Replicação final ---
Chunks com <R: 0 · =R: 6 · >R: 0 · catálogo ≠ réplicas: 0
--- 4. Reparações ---
Falha de A em 2026-12-04T11:46:07.403Z
  MORTA:            +2.0 s
  1.ª REPARACAO:    +2.1 s
  último ACK:       +2.2 s
  chunks reparados: 4
  cópias em excesso removidas depois: 4
--- 5. Zero-knowledge ---
Ficheiros analisados: 52 · textos de referência: 186 · ocorrências de texto em claro: 0
```

(Na simulação `MORTA_MS` = 2 s; com os valores normais conta-se ≈ 10–12 s.)

## 12. Experiências

Com 4 réplicas A, B, C, D, R = 3, α = 1, salvo indicação em contrário. Antes de
cada ensaio, parar tudo e apagar `exec/`. Durante o ensaio, anotar cada falha
em `exec/falhas.txt` (`A;2026-12-04T15:02:10Z`; `date -u +%FT%TZ` dá o instante).
No fim, correr o ArquivoCheck e guardar `exec/` e o relatório.

- **11(a) Figura 4.** `/rajada 90 0`; esperar DURAVEL em `/estado`. `kill -9`
  de A; esperar MORTA e `REPARACAO` até `<R 0`. Escrever 5 registos e logo a
  seguir `kill -9` do líder (antes dos 5 s de selagem). `scripts/apagar-lider.sh`,
  arrancar o líder e, durante os 10 s da janela, relançar A. Esperado:
  `MANIFESTO-IGNORADO;A;v…;antigo`, `RECUPERADO;0;89;90` (os LSN começam em 0),
  `EXCESSO`/`REMOVIDO` e LSN 90–94 perdidos.
- **11(b) Colocação.** `/rajada 400 50` até `SUBREPLICADO`, com
  `TPF_OPTS="-Dtpf.alfa=0|1|2"` no líder. Quotas 8/2/4/6 MB. ArquivoCheck →
  ocupação e desvio-padrão.
- **11(c) Falha de réplica.** `/rajada 300 100` e `kill -9` de uma réplica a
  meio; relançá-la depois da reparação. Repetir 3 vezes com réplicas
  diferentes (as três linhas em `falhas.txt`). ArquivoCheck → secção 4.
- **11(d) Alteração de R.** `/config r 2`, `/config r 4`, `/config r 3`,
  medindo o tempo até `/estado` mostrar `<R 0 · >R 0`. Juntar E (10 MB) com
  `/replica-token` e `/rajada 200 0`; contar em `catalogo.txt` quantos chunks
  novos têm E.
- **11(e) Falha do líder.** `/rajada 300 100`, `kill -9` do líder a meio,
  `scripts/apagar-lider.sh`, arrancar. Comparar os perdidos (ArquivoCheck,
  secção 1) com os do chunk aberto ou à espera de ACK.
- **11(e) variante.** Antes de apagar o líder, copiar o `manifesto.bin` antigo
  de uma réplica (guardar uma cópia logo no início) por cima do atual. Esperado:
  `MANIFESTO-IGNORADO;<id>;v<antiga>;antigo`.
- **11(f) Adulteração.** Com o sistema parado: alterar um byte de um `.bin` em
  B (`printf '\x00' | dd of=<bin> bs=1 seek=100 conv=notrunc`), trocar os
  nomes de dois `.bin` em C e apagar três `.bin` em D. Arrancar e fazer a
  recuperação total. Registar quem deteta: `INTEGRIDADE` na recuperação,
  `INVENTARIO-FALTA` (D), `POSSE_FALHOU` (B, probabilístico: um desafio cobre
  1024 bytes de ≈ 4 KB, por isso ≈ 25 % por desafio), e se houve perda.
- **Falhas 1–6.** Repetir o ensaio indicado com `-Dtpf.falha=<n>` no processo
  certo (secção 10). Falha 4: `kill -STOP <pid>` de uma réplica, `sleep 10`,
  `kill -CONT <pid>`.

## 13. Resultados

> Preencher com os valores medidos. A coluna "esperado" resulta do desenho e
> serve de verificação.

### Métricas de desempenho

| Métrica | Como medir | Esperado | Medido |
|---|---|---|---|
| Latência de `/registar` (fsync) | `instante` do REGISTO vs resposta | ms | |
| Selagem → DURAVEL | SELADO → DURAVEL em eventos | < 100 ms em rede local | |
| Deteção de réplica MORTA | falha → `ESTADO … -> MORTA` | `MORTA_MS` + ≤ 2 s ≈ 10–12 s | |
| Início da reparação | MORTA → 1.ª REPARACAO | ≤ `RECONCILIACAO_MS` = 5 s | |
| Duração da reparação (N chunks) | 1.ª REPARACAO → último ACK | ⌈N/20⌉ rondas | |
| Recuperação total | arranque → RECUPERADO | ≈ 2 × `ESPERA_MANIFESTO_MS` + FETCH | |
| `/recuperar` de 100 LSN | comando → resposta | ≈ n.º de chunks × RTT | |
| Sobrecarga de armazenamento | tamanho do .bin vs registos | padding a 4 KB + 16 B de tag | |
| Desvio-padrão da ocupação α = 0 / 1 / 2 | ArquivoCheck secção 3 | maior com α = 0 | |
| Convergência `/config r` 2 / 4 / 3 | CONFIG → `/estado` estável | 1–2 rondas (≤ 20 chunks/ronda) | |

### Cenários de falha

| Cenário | Escritas aceites durante a falha | Menor n.º de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição automática |
|---|---|---|---|---|---|
| 11(a) A falha + líder perdido | (esperado: sim) | (esperado: 2) | (esperado: 5, LSN 90–94) | HB → MORTA; recuperação total: MANIFESTO-IGNORADO, EXCESSO | (esperado: sim) |
| 11(c) réplica falha em rajada | | | (esperado: 0) | HB → MORTA (+10 s) | |
| 11(d) /config r | | | (esperado: 0) | reconciliador | |
| 11(e) líder falha em rajada | (não, durante a paragem) | | (esperado: chunk aberto) | recuperação total | |
| 11(e) variante (manifesto antigo) | | | | MANIFESTO-IGNORADO | |
| 11(f) adulteração B/C/D | | | (esperado: 0 se houver 1 cópia boa) | INTEGRIDADE / INVENTARIO-FALTA / POSSE_FALHOU | |
| Falha 1 (sem reserva) | | | | réplica: QUOTA | |
| Falha 2 (id sobre o claro) | (sim, mas nada fica DURAVEL) | 0 | (todos se o líder falhar) | réplica: hash inválido | não |
| Falha 3 (ACK antes de gravar) | | (esperado: cópia fantasma) | | INVENTARIO-FALTA / POSSE | |
| Falha 4 (só VIVA contam) | | | 0 | reconciliador (cedo demais) | sim, com EXCESSO depois |
| Falha 5 (1.º manifesto) | | | | — (aceita o antigo) | |
| Falha 6 (nonce fixo) | | | 0 | ArquivoCheck: nonces repetidos | n/a |

## 14. Questões de reflexão

**1. Porque é o catálogo, e não as réplicas, que torna os dados recuperáveis?**
As réplicas guardam blobs opacos com o nome do seu hash: não sabem a que LSN
correspondem, por que ordem vêm, se estão completos, nem se ainda são
necessários. O catálogo dá a lista do que **deve** existir (intervalo de LSN e
tamanho de cada chunk) e **onde** está cada cópia. Sem ele seria preciso
perguntar a todas as réplicas por tudo, decifrar tudo para descobrir os
intervalos, e mesmo assim não haveria forma de saber se faltava algum chunk: um
buraco nos LSN é indistinguível de um chunk que só existia numa réplica
desligada. Também não se saberia que cópias são lixo (chunks apagados) e quais
são válidas, nem o estado DURAVEL. Só com chunks perdia-se a completude e a
localização. O manifesto é esse catálogo, guardado (cifrado) nas réplicas para
sobreviver ao líder. A adoção de chunks na recuperação total (secção 7) só
funciona como complemento: decifra os chunks que aparecem a mais nos
inventários, mas não consegue detetar os que faltam.

**2. Figura 4: o que acontece a c1 quando A regressa com o manifesto v1?**
Na recuperação, A responde a MANIFESTO? com v1 e B, C, D com v2. Os dois
autenticam, mas v2 é a versão mais alta, por isso v1 é ignorado
(`MANIFESTO-IGNORADO;A;v1;antigo`). O catálogo reconstruído diz
c1 = {B, C, D}. A seguir, o INVENTARIO de A lista c1, por isso A é
acrescentado: c1 fica com 4 cópias > R → `EXCESSO` → DELETE à réplica com menos
espaço livre (B na figura) → 3 cópias, e o manifesto v3 é publicado. Uma réplica
não consegue fazer passar um manifesto falso porque o manifesto é AES-256-GCM
com uma DEK derivada da master key (que só o líder tem). Qualquer byte alterado
nos dados, no salt, no nonce ou na versão de chave (estes três estão no aad)
faz a tag falhar. O que uma réplica **consegue** é devolver um manifesto antigo
autêntico. Contra isso, o líder escolhe a versão mais alta entre todas as
respostas, o que exige que pelo menos uma réplica tenha a mais recente. E,
como o número de versão em claro não é autenticado pelo aad definido no
enunciado, pomos a versão também **dentro** do texto cifrado e verificamos que
coincidem (`Recovery.abrirManifesto`). Sem isso, uma réplica podia reetiquetar
v1 como v999 e ganhar.

**3. Que informação dá o manifesto v3 a uma réplica?** O conteúdo nenhuma: a
lista de chunks, os intervalos de LSN, as réplicas e os estados estão
cifrados, e a réplica não tem a chave. Fica a saber apenas metadados: o número
da versão (quantas vezes o catálogo mudou), o tamanho cifrado arredondado a
4 KB (uma ordem de grandeza do número de chunks, porque cada linha tem
≈ 100 bytes) e quando muda. Pelo modelo zero-knowledge, a réplica guarda e
devolve bytes sem os perceber. A fuga que resta é de tamanho e de frequência,
que o padding limita mas não elimina.

**4. Porque é o chunkId calculado sobre o texto cifrado?** (a) Para que quem
não tem a chave possa verificar a integridade. A réplica confirma no STORE que
recebeu os bytes certos, o líder verifica o DATA **antes** de decifrar e o
inventário e o nome do ficheiro são verificáveis por qualquer um. (b) Um hash
do texto em claro seria uma fuga: textos iguais dão o mesmo id, e quem
adivinhar o conteúdo (registos sintéticos, mensagens curtas) confirma-o
calculando o hash (*confirmation-of-file*). Com a **Falha 2** a réplica, que
verifica `SHA-256(bin) = chunkId`, recusa todos os STORE. Nenhum chunk fica
DURAVEL, o reconciliador entra num ciclo de SUBREPLICADO/REPARACAO, e o próprio
`ChunkCrypto.open` do líder falha a verificação do hash. Se o líder falhar,
perde-se tudo.

**5. Onde está no código:**
- **aad**: `ChunkCrypto.aad(salt, nonce, keyVersion)` constrói
  `"tpf-v1" ‖ keyVersion (4 bytes) ‖ salt ‖ nonce`; usado em `seal` e em `open`.
- **Hash antes de decifrar**: `ChunkCrypto.open` começa por
  `sha256Hex(ciphertext)` contra o chunkId (ordem: hash → versão → GCM).
  Também explicitamente em `Recovery.pedirChunk` (comentário
  `// 1) hash ANTES de decifrar`), `Recovery.abrirManifesto` e
  `Reconciler.valido` (bytes de FETCH antes de os reenviar).
- **Versão mais alta**: `Recovery.recuperarTudo` ordena os manifestos recebidos
  por versão decrescente (`ordem.sort(...reversed())`) e aceita o primeiro que
  `abrirManifesto` autentica (hash, GCM e versão cifrada = versão em claro).

**6. Que inconsistência pode haver se o reconciliador ler o catálogo durante um
ACK?** O ACK atualiza o catálogo (`confirmar`), o registo
(`confirmarReserva`: reservados → usados) e o progresso do STORE. A meio, o
reconciliador poderia: (a) ver o progresso já terminado mas o catálogo ainda
sem a cópia e decidir reparar, criando uma 4.ª cópia que depois é removida como
EXCESSO (tráfego desperdiçado); (b) ver a cópia no catálogo com o espaço ainda
reservado, e escolher destinos com o espaço livre subestimado ou contado duas
vezes. Foi evitado com o mesmo monitor: o ACK é processado em métodos
`synchronized` do `ReplicationCoordinator`, e o reconciliador decide dentro de
`coordinator.atomicamente(...)`. Também ignora chunks com STORE pendente
(`emCurso`) e exclui os destinos pendentes (secção 9).

**7. Porque é que as cópias de réplicas SUSPEITA continuam a contar?** Porque
SUSPEITA significa apenas "3 HB em falta" (6 s): um reinício, uma pausa de GC
ou uma falha de rede curta. Reparar nesse momento copia chunks inteiros pela
rede e, quando a réplica volta, obriga a apagar o excesso: o dobro do trabalho
para nada, e em massa se a falha for de rede e atingir várias réplicas. A
MORTA (10 s) é que justifica pagar a reparação. Com a **Falha 4** (`kill -STOP`
de 10 s), a simulação mostra `REPARACAO` durante a suspensão e `EXCESSO` +
`REMOVIDO` depois do `kill -CONT`; sem ela, nenhuma reparação.
_(Acrescentar os números medidos: n.º de REPARACAO e REMOVIDO com e sem a Falha 4.)_

**8. Ensaio 11(e).** _(Preencher: N registos perdidos, LSN x–y.)_ Esperado:
coincidem com os do chunk aberto (selados nunca) mais os de chunks selados
sem nenhuma cópia confirmada. Com 10 registos/s e `SELAGEM_MS` = 5 s, o chunk
aberto tem em média ≈ 25 e no máximo ≈ 50–60 registos. A fase "à espera de
ACK" dura milissegundos em rede local, por isso raramente contribui. Um chunk
selado com 1 ACK mas sem DURAVEL **não** se perde: é adotado na recuperação
total. Tudo isto cabe na janela de durabilidade `SELAGEM_MS + ACK_TIMEOUT_MS`
≈ 9 s (secção 8). O ArquivoCheck tem de mostrar 0 duráveis perdidos.

**9. Porque é que os desafios são pré-calculados e não podem ser
reutilizados?** São pré-calculados porque, na altura da selagem, o líder tem
os bytes. Mais tarde pode já não os ter (`selados/` perdido, recuperação total)
e não precisa de ler 64 KB para verificar uma prova: guarda só
`(início, comprimento, nonce, esperado)`, uns 150 bytes por desafio. A réplica
não consegue prever o intervalo nem o nonce, por isso tem de guardar o chunk
inteiro. Não podem ser reutilizados porque uma réplica desonesta que já viu um
desafio pode guardar só a resposta (32 bytes) e apagar os dados. Se o mesmo
desafio voltasse, passaria sem ter o chunk. Limitações: 8 desafios por chunk
(depois disso o chunk deixa de ser desafiado) e uma prova probabilística (um
byte alterado só é apanhado se cair no intervalo, ≈ 1024/4112 ≈ 25 % por
desafio). A verificação do hash em cada leitura (`INTEGRIDADE`) apanha o
resto.

**10. Que problema surge com vários líderes candidatos que partilham a master
key?** O de acordo. Sem um líder único, dois candidatos ativos ao mesmo tempo
(*split-brain*, por exemplo depois de uma partição) atribuem os mesmos LSN a
registos diferentes, selam chunks em conflito e publicam manifestos com a mesma
versão e conteúdos diferentes. "A versão mais alta" deixa de ser uma ordem
total, e o argumento da questão 5 do E2-03 (um único escritor e chunks
imutáveis dispensam quórum de consistência) deixa de valer. Seria preciso
eleição com consenso (Raft/Paxos), épocas ou mandatos na versão do manifesto e
nos LSN (o par *época, versão*), e réplicas que recusem pedidos de épocas
antigas (*fencing tokens*). Partilhar a master key por várias máquinas aumenta
também a superfície de ataque: comprometer qualquer candidato revela todos os
dados.

## 15. Testes

```bash
./gradlew test
```

- **Unitários (líder):** cifra, chunk, catálogo, colocação, registo,
  `WireMensagensTest` (todas as mensagens E2-04, R dinâmico),
  `CatalogManifestoTest` (manifesto e métodos do reconciliador), `DesafiosTest`
  (desafios e `Pedidos`).
- **Rede (`tpf-replica`, E2-03):** hub, autenticação, STORE/ACK reais por
  WebSocket.
- **Simulação E2-04 (`SimulacaoE204Test`, `ArquivoCheckTest`):** líder e
  réplicas verdadeiros ligados por um hub em memória (`Cluster`), com tempos
  reduzidos (`tpf-replica/build.gradle`). Cobrem:
  - Figura 4: reparação, recuperação total, manifesto antigo ignorado,
    excesso e LSN 90–94 perdidos;
  - `/recuperar` com `selados/` apagado e 2 cópias corrompidas: INTEGRIDADE e
    reposição por FETCH;
  - POSSE_FALHOU e reposição;
  - SUSPEITA sem reparação e Falha 4 com reparação e excesso;
  - `/config r` 3 → 2 → 4 → 3;
  - INVENTARIO com ficheiros apagados;
  - zero-knowledge;
  - manifesto antigo e versão forjada;
  - relatório do ArquivoCheck (0 duráveis perdidos, 0 texto em claro).
