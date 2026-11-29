package cl.duoc.dsy1107.pedidos360.analytics.exception;

public class InvalidKafkaEventException extends RuntimeException {

    public InvalidKafkaEventException(String message) {
        super(message);
    }
}
