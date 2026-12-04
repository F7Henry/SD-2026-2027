package tpf;

import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.entities.Role;
import net.dv8tion.jda.api.entities.channel.concrete.TextChannel;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.InteractionHook;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.interactions.commands.build.OptionData;
import net.dv8tion.jda.api.requests.GatewayIntent;
import net.dv8tion.jda.api.utils.FileUpload;
import org.jetbrains.annotations.NotNull;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Adaptador Discord (JDA) do líder. Toda a lógica do arquivo está em {@link Lider}.
 */
public final class LeaderBot extends ListenerAdapter {
    // Nomes usados para identificar o canal de arquivo e o papel de administração.
    private static final String ARCHIVE_CHANNEL = "arquivo";
    private static final String ADMIN_ROLE = "admin-arquivo";
    private static final int LIMITE_MENSAGEM = 1_900;

    // Identificador do servidor onde o bot deve trabalhar; eventos de outros
    // servidores são ignorados.
    private final String guildId;
    private final Lider lider;
    private final PubSubHub pubSubHub;
    /** /rajada e /recuperar correm aqui, fora das threads do JDA e da selagem. */
    private final ExecutorService tarefas = Executors.newCachedThreadPool();

    public LeaderBot(String guildId) {
        this.guildId = guildId;
        PubSubHub[] hub = new PubSubHub[1];
        this.lider = new Lider(Path.of("."), (recetor, eventos) -> {
            hub[0] = new PubSubHub(Wire.PORTO, Path.of("replicas.txt"), recetor, eventos);
            return hub[0];
        });
        this.pubSubHub = hub[0];
    }

    public static void main(String[] args) throws InterruptedException {
        // O token e o identificador do servidor são lidos do ambiente para não
        // ficarem guardados no código-fonte nem serem enviados para o repositório.
        String token = requiredEnvironment("DISCORD_TOKEN");
        String guildId = requiredEnvironment("DISCORD_GUILD_ID");

        LeaderBot leader = new LeaderBot(guildId);
        Runtime.getRuntime().addShutdownHook(new Thread(leader::fechar));
        // Recuperação total (se for o caso) antes de aceitar comandos.
        leader.lider.arrancar();

        // MESSAGE_CONTENT é um intent privilegiado: sem ele o JDA entrega as
        // mensagens de #arquivo com o conteúdo vazio.
        JDA jda = JDABuilder.createDefault(token)
                .enableIntents(GatewayIntent.MESSAGE_CONTENT)
                .addEventListeners(leader)
                .build()
                .awaitReady();

        Objects.requireNonNull(jda.getGuildById(guildId),
                "DISCORD_GUILD_ID não corresponde a um servidor acessível pelo bot");

        // Comandos registados só no servidor de teste (aparecem logo no autocomplete).
        jda.getGuildById(guildId).updateCommands().addCommands(
                Commands.slash("registar", "Regista um texto no arquivo")
                        .addOption(OptionType.STRING, "texto", "Texto a registar", true),
                Commands.slash("estado", "Mostra o estado do líder, réplicas e chunks"),
                Commands.slash("config", "Configura o fator de replicação")
                        .addOptions(new OptionData(OptionType.STRING, "operacao", "Operação",
                                        true).addChoice("r", "r"),
                                new OptionData(OptionType.INTEGER, "n", "Novo fator R", true)
                                        .setRequiredRange(1, 100)),
                Commands.slash("recuperar", "Recupera um intervalo de registos a partir das réplicas")
                        .addOptions(new OptionData(OptionType.INTEGER, "de", "LSN inicial", true)
                                .setRequiredRange(0, Integer.MAX_VALUE),
                                new OptionData(OptionType.INTEGER, "ate", "LSN final", true)
                                .setRequiredRange(0, Integer.MAX_VALUE)),
                Commands.slash("replica-token", "Gera um token de uso único para réplica"),
                Commands.slash("replica-remover", "Remove uma réplica")
                        .addOption(OptionType.STRING, "id", "Identificador da réplica", true),
                Commands.slash("rajada", "Injeta registos sintéticos")
                        .addOptions(new OptionData(OptionType.INTEGER, "n", "Número de registos", true)
                                        .setRequiredRange(1, 100000),
                                new OptionData(OptionType.INTEGER, "intervaloms", "Intervalo em ms", true)
                                        .setRequiredRange(0, Integer.MAX_VALUE))
        ).queue();

        // Remove os comandos de outros servidores onde o bot ainda esteja.
        jda.getGuilds().stream()
                .filter(guild -> !guildId.equals(guild.getId()))
                .forEach(guild -> guild.updateCommands().queue());
    }

    private void fechar() {
        tarefas.shutdownNow();
        lider.close();
        try {
            pubSubHub.stop();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void onSlashCommandInteraction(@NotNull SlashCommandInteractionEvent event) {
        if (event.getGuild() == null || !guildId.equals(event.getGuild().getId())) {
            return;
        }
        String name = event.getName();
        if (requiresAdmin(name) && !hasAdminRole(event.getMember())) {
            event.reply("Permissão recusada: é necessário o papel `admin-arquivo`.").setEphemeral(true).queue();
            return;
        }
        switch (name) {
            case "registar" -> {
                try {
                    Registo registo = lider.registar(event.getUser().getName(), "comando",
                            event.getOption("texto").getAsString());
                    event.reply("Registo persistido com LSN " + registo.lsn()).queue();
                } catch (RuntimeException exception) {
                    event.reply("Não foi possível persistir o registo: "
                            + exception.getMessage()).setEphemeral(true).queue();
                }
            }
            case "estado" -> event.reply(limitar(lider.estado())).queue();
            case "config" -> handleConfig(event);
            case "recuperar" -> handleRecovery(event);
            case "replica-token" -> event.reply("Token de uso único (válido por 10 minutos):\n`"
                    + pubSubHub.gerarToken() + "`").setEphemeral(true).queue();
            case "replica-remover" -> {
                String id = event.getOption("id").getAsString();
                boolean removed = pubSubHub.removerReplica(id);
                if (removed) {
                    lider.esquecerReplica(id);
                }
                event.reply(removed ? "Réplica removida: " + id
                        + ". As cópias que tinha vão ser repostas pelo reconciliador."
                        : "Réplica não encontrada: " + id).setEphemeral(true).queue();
            }
            case "rajada" -> handleBurst(event);
            default -> event.reply("Comando desconhecido.").setEphemeral(true).queue();
        }
    }

    @Override
    public void onMessageReceived(@NotNull MessageReceivedEvent event) {
        // Ignora bots (evita ciclos) e mensagens de outros servidores ou canais.
        if (event.getAuthor().isBot()) {
            return;
        }
        if (event.getGuild() == null || !guildId.equals(event.getGuild().getId())) {
            return;
        }
        if (event.getChannel() instanceof TextChannel channel
                && ARCHIVE_CHANNEL.equals(channel.getName())) {
            try {
                Registo registo = lider.registar(event.getAuthor().getName(), channel.getName(),
                        event.getMessage().getContentRaw());
                channel.sendMessage("Registo persistido com LSN " + registo.lsn()).queue();
            } catch (RuntimeException exception) {
                channel.sendMessage("Não foi possível persistir o registo.").queue();
            }
        }
    }

    private void handleBurst(SlashCommandInteractionEvent event) {
        long count = event.getOption("n").getAsLong();
        long interval = event.getOption("intervaloms").getAsLong();
        event.deferReply().queue(hook -> tarefas.execute(() -> {
            try {
                for (long i = 0; i < count; i++) {
                    lider.registar("rajada", "comando", "registo-sintetico-" + (i + 1));
                    if (interval > 0 && i + 1 < count) {
                        Thread.sleep(interval);
                    }
                }
                hook.editOriginal("Rajada concluída: " + count + " registos.").queue();
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                hook.editOriginal("Rajada interrompida.").queue();
            } catch (RuntimeException exception) {
                hook.editOriginal("Rajada falhou: " + exception.getMessage()).queue();
            }
        }));
    }

    private void handleConfig(SlashCommandInteractionEvent event) {
        long n = event.getOption("n").getAsLong();
        if (n < Wire.W_MIN || n > 100) {
            event.reply("Argumento inválido: `n` tem de estar entre W_MIN = " + Wire.W_MIN
                    + " e 100 (com R < W_MIN nenhum chunk ficaria DURAVEL).")
                    .setEphemeral(true).queue();
            return;
        }
        int antigo = lider.configurarR((int) n);
        long registadas = lider.numeroReplicas();
        event.reply("R alterado de " + antigo + " para " + n + ". O reconciliador vai "
                + (n > antigo ? "criar as cópias em falta" : n < antigo
                ? "remover as cópias em excesso" : "manter as cópias")
                + " nas próximas rondas."
                + (n > registadas ? "\nAviso: só há " + registadas
                + " réplicas registadas; os chunks vão ficar subreplicados." : "")).queue();
    }

    private void handleRecovery(SlashCommandInteractionEvent event) {
        long from = event.getOption("de").getAsLong();
        long to = event.getOption("ate").getAsLong();
        if (from > to) {
            event.reply("Argumentos inválidos: `de` não pode ser maior que `ate`.").setEphemeral(true).queue();
            return;
        }
        event.deferReply().queue(hook -> tarefas.execute(() -> responderRecuperacao(hook, from, to)));
    }

    private void responderRecuperacao(InteractionHook hook, long from, long to) {
        try {
            Recovery.Resultado resultado = lider.recuperar(from, to);
            StringBuilder resumo = new StringBuilder("**/recuperar ").append(from).append(' ')
                    .append(to).append("**: ").append(resultado.registos().size())
                    .append(" registos\nRéplicas usadas: ")
                    .append(resultado.replicasUsadas().isEmpty() ? "nenhuma"
                            : String.join(", ", resultado.replicasUsadas()));
            if (!resultado.falhasIntegridade().isEmpty()) {
                resumo.append("\nFalhas de integridade: ")
                        .append(String.join("; ", resultado.falhasIntegridade()));
            }
            if (!resultado.emFalta().isEmpty()) {
                resumo.append("\nLSN em falta: ").append(String.join("; ", resultado.emFalta()));
            }
            StringBuilder linhas = new StringBuilder();
            for (Registo registo : resultado.registos()) {
                linhas.append(registo.lsn()).append(" | ").append(registo.instante())
                        .append(" | ").append(registo.autor()).append(" | ")
                        .append(registo.canal()).append(" | ").append(registo.texto())
                        .append('\n');
            }
            String inline = resumo + "\n```\n" + linhas + "```";
            if (resultado.registos().isEmpty()) {
                hook.editOriginal(limitar(resumo.toString())).queue();
            } else if (inline.length() <= LIMITE_MENSAGEM) {
                hook.editOriginal(inline).queue();
            } else {
                // Demasiados registos para uma mensagem: vão em anexo (precisa de Attach Files).
                hook.editOriginal(limitar(resumo + "\n(registos em anexo)")).queue();
                hook.sendMessage("Registos " + from + "–" + to + ":")
                        .addFiles(FileUpload.fromData(
                                linhas.toString().getBytes(StandardCharsets.UTF_8),
                                "recuperar-" + from + "-" + to + ".txt"))
                        .queue();
            }
        } catch (RuntimeException exception) {
            hook.editOriginal("Recuperação falhou: " + exception.getMessage()).queue();
        }
    }

    private static String limitar(String texto) {
        return texto.length() <= LIMITE_MENSAGEM ? texto
                : texto.substring(0, LIMITE_MENSAGEM - 10) + "\n…";
    }

    private static boolean requiresAdmin(String command) {
        return command.equals("config") || command.equals("replica-token")
                || command.equals("replica-remover") || command.equals("rajada");
    }

    private static boolean hasAdminRole(Member member) {
        return member != null && member.getRoles().stream()
                .map(Role::getName)
                .anyMatch(ADMIN_ROLE::equals);
    }

    private static String requiredEnvironment(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Defina a variável de ambiente " + name);
        }
        return value;
    }
}
