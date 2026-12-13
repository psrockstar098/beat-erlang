package beat;

/** A {@code -ERR <message>} reply from the server; message preserved verbatim. */
public final class ServerError extends BeatException {
    private final String serverMessage;

    public ServerError(String serverMessage) {
        super(Kind.SERVER, "-ERR " + serverMessage);
        this.serverMessage = serverMessage;
    }

    /** The text after {@code -ERR }, exactly as the server sent it. */
    public String serverMessage() { return serverMessage; }
}
