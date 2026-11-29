package cl.duoc.dsy1107.pedidos360.kafkaadmin.exception;

public final class AdminExceptions {
    private AdminExceptions() {}
    public static class NotFoundException extends RuntimeException {
        public NotFoundException(String message) { super(message); }
    }
    public static class ConflictException extends RuntimeException {
        public ConflictException(String message) { super(message); }
    }
    public static class UnavailableException extends RuntimeException {
        public UnavailableException(String message) { super(message); }
    }
    public static class TimeoutException extends RuntimeException {
        public TimeoutException(String message) { super(message); }
    }
    public static class ForbiddenException extends RuntimeException {
        public ForbiddenException(String message) { super(message); }
    }
}
