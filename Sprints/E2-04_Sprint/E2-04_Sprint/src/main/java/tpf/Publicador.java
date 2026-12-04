package tpf;

/**
 * Publicação num tópico do hub. Implementado pelo {@link PubSubHub}; existe como
 * interface para o líder poder ser testado com um hub em memória.
 */
public interface Publicador {
    void publish(String topico, String mensagem);
}
