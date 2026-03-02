import express from "express";
import cors from "cors";
import http from "http";
import { WebSocketServer, WebSocket } from "ws";
import axios from "axios";
import {
  createOrUpdateSession,
  attachSocketToSession,
  getSession,
  deleteSession
} from "./sessionStore";

const PORT = Number(process.env.PORT) || 3000;
const ALLOWED_RESUME_HOST = process.env.ALLOWED_RESUME_HOST || "";

if (!ALLOWED_RESUME_HOST) {
  console.warn(
    "WARNING: ALLOWED_RESUME_HOST is not set. Resume URL validation will fail."
  );
}

const app = express();

/**
 * Security: limit JSON body size
 */
app.use(express.json({ limit: "100kb" }));

/**
 * Optional: restrict origins in production
 */
app.use(
  cors({
    origin: process.env.CORS_ORIGIN
      ? process.env.CORS_ORIGIN.split(",")
      : "*"
  })
);

app.get("/health", (_req, res) => {
  res.json({ status: "ok" });
});

/**
 * n8n → backend: start session & push question
 */
app.post("/sessions/start", async (req, res) => {
  try {
    const { sessionId, resumeUrl, question } = req.body || {};

    if (!sessionId || typeof sessionId !== "string") {
      return res.status(400).json({ error: "sessionId is required" });
    }

    if (!resumeUrl || typeof resumeUrl !== "string") {
      return res.status(400).json({ error: "resumeUrl is required" });
    }

    // Validate resume URL
    let parsedUrl: URL;
    try {
      parsedUrl = new URL(resumeUrl);
    } catch {
      return res.status(400).json({ error: "invalid_resume_url" });
    }

    if (
      ALLOWED_RESUME_HOST &&
      parsedUrl.hostname !== ALLOWED_RESUME_HOST
    ) {
      return res.status(400).json({ error: "resume_url_not_allowed" });
    }

    const session = createOrUpdateSession(
      sessionId,
      resumeUrl,
      question
    );

    // If browser already connected, deliver immediately
    if (
      session.socket &&
      session.socket.readyState === WebSocket.OPEN
    ) {
      const payload = {
        type: "question",
        sessionId,
        payload: question
      };

      session.socket.send(JSON.stringify(payload));
    }

    return res.status(202).json({ status: "accepted" });
  } catch (err) {
    console.error("Error in /sessions/start:", err);
    return res.status(500).json({ error: "internal_error" });
  }
});

app.post("/sessions/push", (req, res) => {
  try {
    const { sessionId, questionId, questionText, options } = req.body || {};

    if (!sessionId || typeof sessionId !== "string") {
      return res.status(400).json({ error: "sessionId is required" });
    }

    const existing = getSession(sessionId);

    const questionPayload = {
      questionId,
      questionText,
      options,
      timestamp: new Date().toISOString(),
    };

    if (existing) {
      // Sesión existe → actualizar
      createOrUpdateSession(existing.sessionId, existing.resumeUrl, questionPayload);

      // Si el socket ya está conectado, entregar inmediatamente
      if (existing.socket && existing.socket.readyState === WebSocket.OPEN) {
        existing.socket.send(JSON.stringify({
          type: "question",
          sessionId,
          payload: questionPayload
        }));
      }
    } else {
      // Sesión NO existe → crear sin resumeUrl (llegará luego con /sessions/start)
      createOrUpdateSession(sessionId, "", questionPayload);
      console.log(`Session ${sessionId} auto-created by /sessions/push`);
    }

    return res.json({ status: "question_stored" });
  } catch (error) {
    console.error("Error in /sessions/push:", error);
    return res.status(500).json({ error: "Internal server error" });
  }
});

const server = http.createServer(app);

/**
 * Browser WebSocket endpoint
 * ws://host/ws?sessionId=...
 */
const wss = new WebSocketServer({
  server,
  path: "/ws"
});

wss.on("connection", (socket, req) => {
  try {
    const url = new URL(req.url || "", `http://${req.headers.host}`);
    const sessionId = url.searchParams.get("sessionId");

    if (!sessionId) {
      socket.close(1008, "sessionId query param required");
      return;
    }

    const session = attachSocketToSession(sessionId, socket);

    if (!session) {
      socket.close(1008, "Invalid or expired session");
      return;
    }

    console.log(`WebSocket connected for session ${sessionId}`);

    // Deliver pending question if exists
    if (
      session.questionPayload &&
      socket.readyState === WebSocket.OPEN
    ) {
      socket.send(
        JSON.stringify({
          type: "question",
          sessionId,
          payload: session.questionPayload
        })
      );
    }

    socket.on("message", async (data) => {
      try {
        let msg: any;

        try {
          msg = JSON.parse(String(data));
        } catch {
          console.warn("Invalid JSON received via WebSocket");
          return;
        }

        if (
          !msg ||
          typeof msg !== "object" ||
          msg.type !== "answer"
        ) {
          console.warn("Unknown or invalid WebSocket message", msg);
          return;
        }

        const sid =
          typeof msg.sessionId === "string"
            ? msg.sessionId
            : sessionId;

        const answerPayload = msg.payload;
        const s = getSession(sid);

        if (!s || !s.resumeUrl) {
          console.warn(
            `No valid session/resumeUrl for sessionId=${sid}`
          );
          return;
        }

        try {
          await axios.post(
            s.resumeUrl,
            {
              sessionId: sid,
              answer: answerPayload
            },
            {
              timeout: 15000
            }
          );

          console.log(`Answer delivered for session ${sid}`);

          deleteSession(sid);

          if (socket.readyState === WebSocket.OPEN) {
            socket.close(1000, "session_complete");
          }
        } catch (postErr) {
          console.error(
            "Error posting answer to resumeUrl:",
            postErr
          );

          if (socket.readyState === WebSocket.OPEN) {
            socket.send(
              JSON.stringify({
                type: "error",
                sessionId: sid,
                message:
                  "Failed to deliver answer to server"
              })
            );
          }
        }
      } catch (err) {
        console.error("Error handling WebSocket message:", err);
      }
    });

    socket.on("close", () => {
      console.log(`WebSocket closed for session ${sessionId}`);
      // Session remains until TTL expires unless explicitly deleted
    });

    socket.on("error", (err) => {
      console.error(
        `WebSocket error for session ${sessionId}:`,
        err
      );
    });
  } catch (err) {
    console.error("WebSocket connection error:", err);
    socket.close(1011, "internal_error");
  }
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Server running on port ${PORT}`);
});

