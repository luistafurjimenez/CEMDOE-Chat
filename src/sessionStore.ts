import WebSocket from "ws";

export interface Session {
  sessionId: string;
  resumeUrl: string;
  socket?: WebSocket;
  questionPayload?: unknown;
  timeoutId?: NodeJS.Timeout;
}

const sessions = new Map<string, Session>();

// 30 minutes TTL
const SESSION_TTL_MS = 30 * 60 * 1000;

/**
 * Internal helper to start/reset TTL timer
 */
function startSessionTimer(session: Session): void {
  if (session.timeoutId) {
    clearTimeout(session.timeoutId);
  }

  session.timeoutId = setTimeout(() => {
    // Close socket if still open
    if (
      session.socket &&
      session.socket.readyState === WebSocket.OPEN
    ) {
      session.socket.close();
    }

    sessions.delete(session.sessionId);
  }, SESSION_TTL_MS);
}

/**
 * Creates a new session or updates existing one.
 * Does NOT remove attached socket if already present.
 */
export function createOrUpdateSession(
  sessionId: string,
  resumeUrl: string,
  questionPayload?: unknown
): Session {
  const existing = sessions.get(sessionId);

  const session: Session = {
    sessionId,
    resumeUrl,
    socket: existing?.socket,
    questionPayload:
      questionPayload !== undefined
        ? questionPayload
        : existing?.questionPayload
  };

  startSessionTimer(session);
  sessions.set(sessionId, session);

  return session;
}

/**
 * Attaches a WebSocket to an existing session.
 * Does NOT create session automatically.
 */
export function attachSocketToSession(
  sessionId: string,
  socket: WebSocket
): Session | undefined {
  const session = sessions.get(sessionId);

  if (!session) {
    return undefined;
  }

  session.socket = socket;
  startSessionTimer(session);
  sessions.set(sessionId, session);

  return session;
}

/**
 * Retrieves session by ID
 */
export function getSession(sessionId: string): Session | undefined {
  return sessions.get(sessionId);
}

/**
 * Deletes session safely and clears resources
 */
export function deleteSession(sessionId: string): void {
  const session = sessions.get(sessionId);

  if (!session) return;

  if (session.timeoutId) {
    clearTimeout(session.timeoutId);
  }

  if (
    session.socket &&
    session.socket.readyState === WebSocket.OPEN
  ) {
    session.socket.close();
  }

  sessions.delete(sessionId);
}