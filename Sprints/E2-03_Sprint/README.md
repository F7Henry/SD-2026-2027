# Sprint E2-03 — Comunicação Líder–Réplicas

O líder Discord recebe registos, sela-os em chunks cifrados e replica os bytes
cifrados por um hub pub/sub WebSocket. O projeto Gradle `tpf-replica` é um
subprojeto executável separado. As réplicas nunca recebem a master key, o
catálogo do líder ou registos em claro.

## Pré-requisitos e configuração

- Java 17 ou superior; o wrapper incluído usa Gradle 9.2.1 e compila para Java 17.
- Um bot Discord com o intent **Message Content** ativado.
- No servidor, criar o canal `arquivo` e o papel `admin-arquivo`. O bot precisa
  dos scopes `bot` e `applications.commands`, e de permissões para ver e escrever
  no canal.

O token Discord e o ID do servidor são variáveis de ambiente e não devem ser
guardados no código ou partilhados:

```bash
export DISCORD_TOKEN="token-local-do-bot"
export DISCORD_GUILD_ID="id-do-servidor"
./gradlew test
./gradlew run
```

No PowerShell:

```powershell
$env:DISCORD_TOKEN = "token-local-do-bot"
$env:DISCORD_GUILD_ID = "id-do-servidor"
.\gradlew.bat test
.\gradlew.bat run
```

O hub WebSocket escuta por predefinição em `ws://localhost:8765`. O valor pode
ser alterado com `-Dtpf.porto=<porto>` através de `JAVA_TOOL_OPTIONS`.

## Arrancar réplicas

No Discord, um administrador com o papel `admin-arquivo` executa
`/replica-token`. A resposta é efémera e contém um token válido durante 10
minutos. Entrega-o diretamente ao operador da réplica, que o usa apenas no
primeiro arranque:

```bash
./gradlew runReplica --args="replica-1 ws://localhost:8765 10485760 <token>"
```

Inicia cada réplica num terminal separado, com um `id`, token e quota próprios.
Depois do primeiro registo validado, a réplica persiste as chaves Ed25519 e um
marcador local; nos arranques seguintes o token é omitido:

```bash
./gradlew runReplica --args="replica-1 ws://localhost:8765 10485760"
./gradlew runReplica --args="replica-2 ws://localhost:8765 10485760"
./gradlew runReplica --args="replica-3 ws://localhost:8765 10485760"
```

Cada réplica guarda as chaves em `dados-<id>/`, os ficheiros cifrados em
`dados-<id>/chunks/` e eventos em `eventos-<id>.txt`. Para autorizar de novo
uma réplica cujo registo foi revogado ou apagado, o administrador gera outro
token e o operador remove manualmente o marcador `dados-<id>/registada` antes
de a iniciar. A chave privada Ed25519 tem permissões apenas para o dono.

## Protocolo WebSocket

As mensagens são texto UTF-8, com campos separados por `;`; os bytes binários
são Base64. Os tópicos têm estes sentidos:

| Tópico | Publicador | Subscritor | Finalidade |
|---|---|---|---|
| `tpf-r-<id>` | líder | apenas a réplica `<id>` | pedidos `STORE` dirigidos |
| `tpf-ctl` | líder | todas as réplicas | difusão, reservado para sprint seguinte |
| `tpf-lider` | réplicas | líder em processo | `HB`, `INVENTARIO` e `ACK` |

Sequência de autenticação:

```text
Réplica -> hub: OLA;<id>;<chavePublicaB64>;<token>   (primeiro registo)
Réplica -> hub: OLA;<id>                            (ligações seguintes)
Hub -> réplica: DESAFIO;<nonceB64>
Réplica -> hub: PROVA;<id>;<assinaturaB64>
Hub -> réplica: AUTENTICADA;<id>
Réplica -> hub: SUB;tpf-r-<id>
Réplica -> hub: SUB;tpf-ctl
```

O nonce tem 32 bytes aleatórios e muda em cada ligação. A réplica assina, com
Ed25519 e UTF-8, `tpf-registo|<id>|<nonceB64>`. O hub verifica a assinatura
usando a chave X.509 recebida no primeiro registo ou a chave já persistida em
`replicas.txt`. Só após uma prova válida o token é consumido e o par
`id;chavePublicaB64` é gravado atomicamente.

Depois da autenticação:

```text
Réplica -> hub: PUB;tpf-lider;HB;<id>;<usados>;<quota>
Réplica -> hub: PUB;tpf-lider;INVENTARIO;<id>;<chunkId1>,<chunkId2>,...
Réplica -> hub: PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>
Líder -> réplica: PUB;tpf-r-<id>;STORE;<chunkId>;<hdrB64>;<binB64>
```

Uma réplica só pode subscrever `tpf-r-<seu id>` e `tpf-ctl`, e só pode publicar
em `tpf-lider`. O líder valida o `id` do `ACK` contra o id autenticado da ligação,
o hash contra `chunkId` e se aquela réplica recebeu o `STORE`.

`STORE` guarda apenas o `.bin` cifrado e o `.hdr`; a réplica valida quota e
SHA-256 e grava ambos por ficheiros temporários e `ATOMIC_MOVE`. O `ACK` só é
publicado após as duas gravações. Um pedido repetido de um chunk já persistido
responde com o mesmo `ACK`, sem reescrever os ficheiros.

## Parâmetros configuráveis

As propriedades da JVM são:

| Propriedade | Predefinição | Uso |
|---|---:|---|
| `tpf.porto` | 8765 | porta do hub |
| `tpf.periodoHbMs` | 2000 | intervalo entre heartbeats |
| `tpf.suspeitaMs` | 6000 | transição para `SUSPEITA` |
| `tpf.mortaMs` | 10000 | transição para `MORTA` |
| `tpf.tokenValidadeMs` | 600000 | validade do token |
| `tpf.R` | 3 | fator de replicação |
| `tpf.W_MIN` | 2 | mínimo absoluto de `ACK` |
| `tpf.ackTimeoutMs` | 4000 | espera por uma ronda |
| `tpf.maxRondas` | 3 | máximo de rondas de colocação |
| `tpf.margemBytes` | 65536 | margem livre exigida |
| `tpf.alfa` | 1.0 | peso do espaço livre |
| `tpf.backoffMinMs` | 1000 | atraso mínimo de religação |
| `tpf.backoffMaxMs` | 30000 | atraso máximo de religação |

A maioria não é configurada separadamente: é `floor(R/2)+1`. O chunk só fica
`DURAVEL` com pelo menos `max(W_MIN, floor(R/2)+1)` confirmações válidas.
Com `R=3` são 2 confirmações; com `R=5` são 3.

## Persistência e concorrência

- O líder mantém `registos.log`, `eventos-lider.txt`, `master.key`, `selados/`,
  `replicas.txt` e `catalogo.txt`. O catálogo tem uma linha
  `chunkId;lsnDe;lsnAte;tamanho;replicas;estado` por chunk e é reescrito
  atomicamente quando muda.
- O `LeaderBot` recebe eventos JDA e sela chunks no temporizador. A secção
  sincronizada de `registar` protege o chunk partilhado; `RegistoStore` também
  sincroniza atribuição/persistência de LSNs.
- `ReplicaRegistry` sincroniza heartbeats, estados, ocupação e seleção+reserva
  numa única operação. O monitor de heartbeats e os timeouts de `ACK` usam
  temporizadores próprios.
- `Catalog` sincroniza atualizações e gravação atómica. `ReplicationCoordinator`
  sincroniza a validação de ACKs e o estado das rondas. Callbacks WebSocket podem
  ocorrer em paralelo; `PubSubHub` usa mapas concorrentes e sincroniza o registo
  persistente de chaves.
- A réplica serializa `STORE` por ligação; a quota, escrita dos ficheiros e
  atualização de `usados` acontecem antes do `ACK`.

Eventos importantes do líder incluem `STORE`, `ACK`, `ACK-REJEITADO`, `DURAVEL`,
`SUBREPLICADO`, `RONDA` e transições de estado. Eventos da réplica incluem
`LIGADO`, `DESLIGADO`, `RELIGAR`, `STORE`, `QUOTA` e `ERRO`.

## Testes

Executar a partir desta pasta:

```bash
./gradlew test
```

A suíte cobre cifra e formato dos chunks, catálogo e reinício, reservas
concorrentes, estados de heartbeat, distribuição aproximada do rendezvous
hashing, autenticação/token de uso único, rejeição de prova repetida e de
subscrições ilegais, persistência de `STORE` e rejeição por quota.

## Questões de reflexão

1. **Porque é necessário o token se existe Ed25519?** A assinatura prova que o
   cliente controla uma chave privada, não que foi autorizado a entrar. O token
   é a autorização temporária de adesão, entregue pelo administrador. Se for
   intercetado dentro dos 10 minutos, alguém pode tentar registá-lo primeiro
   com a sua própria chave; o desafio impede que outra pessoa use a chave
   privada da réplica, mas o token deve ser entregue por canal seguro.
2. **Porque assinar o prefixo e o id além do nonce?** O nonce prova frescura,
   o id liga a prova à identidade alegada e o prefixo separa esta assinatura
   de outros usos da mesma chave (domain separation).
3. **Porque selecionar e reservar na mesma secção sincronizada?** Sem isso,
   duas selagens poderiam observar os mesmos bytes livres, escolher a mesma
   réplica e reservar mais espaço do que a quota permite.
4. **Porque exigir `W_MIN` e maioria?** O mínimo impede que uma configuração
   pequena de `R` reduza a durabilidade a uma única cópia; a maioria escala com
   `R`. Com `R=5` são necessárias 3 confirmações. `W=1` perde resiliência se a
   única cópia falhar; exigir `R` confirmações aumenta a durabilidade, mas pode
   impedir progresso quando uma réplica está indisponível.
5. **Porque não há problema de consistência de quórum multi-escritor?** Há um
   único líder e os chunks são imutáveis e identificados pelo hash do
   ciphertext. O mesmo identificador não representa duas atualizações
   concorrentes; a maioria serve aqui para durabilidade e não para ordenar
   escritas de vários líderes.
6. **Qual o efeito de `alfa`?** `alfa=1` torna a probabilidade proporcional ao
   espaço livre; `alfa=2` amplifica a diferença. Com `alfa=0`, o espaço livre
   deixa de pesar na pontuação e as réplicas elegíveis ficam com peso igual,
   embora o hash continue a desempatar aleatoriamente de forma determinística.
7. **Porque só enviar `ACK` depois de `ATOMIC_MOVE`?** O ACK informa o líder
   de que a cópia já está persistida. Enviá-lo antes permitiria declarar o
   chunk durável mesmo que o processo falhasse antes de gravar os ficheiros.
8. **Porque usar o id autenticado da ligação no ACK?** O campo escrito pela
   réplica é entrada não confiável. O id associado pelo hub à sessão autenticada
   não pode ser substituído por outra réplica no conteúdo da mensagem.

## Âmbito

Manifesto cifrado, reconciliação/reparação, `DELETE`, desafios `POSSE?`,
`FETCH`, recuperação pelas réplicas e `ArquivoCheck` ficam para sprints
seguintes. `/config` e `/recuperar` mantêm a resposta provisória anterior.
