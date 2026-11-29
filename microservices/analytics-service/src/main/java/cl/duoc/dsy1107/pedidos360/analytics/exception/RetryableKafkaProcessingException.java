package cl.duoc.dsy1107.pedidos360.analytics.exception;

public class RetryableKafkaProcessingException extends RuntimeException {

    public RetryableKafkaProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}
