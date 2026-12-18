import { useCallback, useEffect, useRef, useState } from "react";
import type { TelemetryEvent } from "../types/telemetry";

export type SocketStatus = "connecting" | "connected" | "disconnected";

const MAX_BUFFER_EVENTS = 2000;

export function useTelemetrySocket(wsUrl: string) {
  const [events, setEvents] = useState<TelemetryEvent[]>([]);
  const [status, setStatus] = useState<SocketStatus>("connecting");
  const retryAttemptRef = useRef(0);
  const timerRef = useRef<number | null>(null);
  const wsRef = useRef<WebSocket | null>(null);
  const unmountedRef = useRef(false);

  const clearEvents = useCallback(() => {
    setEvents([]);
  }, []);

  useEffect(() => {
    unmountedRef.current = false;

    const connect = () => {
      if (unmountedRef.current) return;
      setStatus("connecting");
      const ws = new WebSocket(wsUrl);
      wsRef.current = ws;

      ws.onopen = () => {
        if (unmountedRef.current) return;
        retryAttemptRef.current = 0;
        setStatus("connected");
      };

      ws.onmessage = (msg) => {
        if (unmountedRef.current) return;
        try {
          const parsed = JSON.parse(String(msg.data)) as TelemetryEvent;
          setEvents((prev) => {
            const next = [...prev, parsed];
            if (next.length > MAX_BUFFER_EVENTS) {
              return next.slice(next.length - MAX_BUFFER_EVENTS);
            }
            return next;
          });
        } catch {
          // Ignore malformed telemetry payload
        }
      };

      ws.onerror = () => {
        ws.close();
      };

      ws.onclose = () => {
        if (unmountedRef.current) return;
        setStatus("disconnected");
        const attempt = retryAttemptRef.current;
        retryAttemptRef.current = attempt + 1;
        const backoffMs = Math.min(15_000, 500 * Math.pow(2, attempt));
        timerRef.current = window.setTimeout(connect, backoffMs);
      };
    };

    connect();

    return () => {
      unmountedRef.current = true;
      if (timerRef.current !== null) {
        window.clearTimeout(timerRef.current);
      }
      if (wsRef.current) {
        wsRef.current.close();
      }
    };
  }, [wsUrl]);

  return { events, status, clearEvents };
}
