package cl.duoc.dsy1107.pedidos360.metrics.exception;

public class InvalidKafkaEventException extends RuntimeException {

    public InvalidKafkaEventException(String message) {
        super(message);
    }
}
