"use client";

import {
  useCallback,
  useEffect,
  useId,
  useRef,
  useState,
  useSyncExternalStore,
  type FormEvent,
  type KeyboardEvent,
} from "react";
import ReactMarkdown from "react-markdown";

// ─────────────────────────────────────────────────────────────
// CONFIG
// ─────────────────────────────────────────────────────────────

const DEFAULT_ENDPOINT =
  "https://portfolio-chatbot-cf1dfc6c.fastapicloud.dev/response";
const REQUEST_TIMEOUT_MS = 45_000; // hosted APIs can cold-start
const MAX_LENGTH = 1000;
const DEFAULT_GREETING =
  "Hello. Ask about the projects on this page, the stack behind them, or what working together would look like.";
const DEFAULT_SUGGESTIONS = [
  "What has Anupam built?",
  "Which stack does he use?",
  "How does a project start?",
];

// Only used if the API ever wraps its answer in JSON instead of returning a
// bare string. Anything else is treated as an error, never invented.
const ANSWER_KEYS = [
  "answer",
  "response",
  "reply",
  "text",
  "message",
  "content",
  "output",
  "result",
] as const;

// ─────────────────────────────────────────────────────────────
// TYPES
// ─────────────────────────────────────────────────────────────

interface Turn {
  id: number;
  role: "user" | "bot";
  text: string;
}

interface Failure {
  question: string;
  message: string;
  detail?: string;
}

export interface ChatbotProps {
  /** Override the POST endpoint. Receives `{ question }`, returns a string. */
  endpoint?: string;
  greeting?: string;
  suggestions?: string[];
}

class RequestError extends Error {
  detail?: string;
  constructor(message: string, detail?: string) {
    super(message);
    this.name = "RequestError";
    this.detail = detail;
  }
}

// ─────────────────────────────────────────────────────────────
// REQUEST LOGIC
// ─────────────────────────────────────────────────────────────

function extractAnswer(payload: unknown): string | null {
  if (typeof payload === "string") return payload.trim() || null;
  if (payload && typeof payload === "object") {
    const record = payload as Record<string, unknown>;
    for (const key of ANSWER_KEYS) {
      const value = record[key];
      if (typeof value === "string" && value.trim()) return value.trim();
    }
  }
  return null;
}

function extractStreamText(payload: unknown): string {
  if (typeof payload === "string") return payload;
  if (Array.isArray(payload)) return payload.map(extractStreamText).join("");
  if (!payload || typeof payload !== "object") return "";

  const record = payload as Record<string, unknown>;
  for (const key of [
    "token",
    "delta",
    "text",
    "content",
    "response",
    "answer",
    "output",
    "choices",
  ]) {
    const text = extractStreamText(record[key]);
    if (text) return text;
  }
  return "";
}

function decodeStreamEvent(data: string): string {
  if (data === "[DONE]") return "";
  try {
    return extractStreamText(JSON.parse(data));
  } catch {
    return data;
  }
}

async function requestAnswer(
  endpoint: string,
  question: string,
  signal: AbortSignal,
  onStream: (answer: string) => void,
): Promise<string> {
  let res: Response;
  try {
    res = await fetch(endpoint, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "text/event-stream, text/plain, application/json",
      },
      body: JSON.stringify({ question }),
      signal,
    });
  } catch (err) {
    if (signal.aborted) throw err; // timeout or reset; the caller decides
    // Browsers reject fetch() with the same opaque TypeError for offline,
    // DNS failure and CORS blocks, so the detail names the likely causes.
    const reason = err instanceof Error ? err.message : String(err);
    const origin =
      typeof window !== "undefined" ? window.location.origin : "this origin";
    throw new RequestError(
      "I couldn’t reach the assistant. Check your connection and try again.",
      `${reason}. If your connection is fine, the browser is most likely blocking a cross-origin request: the API has to answer the OPTIONS preflight and send Access-Control-Allow-Origin for ${origin}.`,
    );
  }

  if (!res.ok) {
    const raw = await res.text();
    throw new RequestError(
      res.status === 429
        ? "Plenty of questions at once. Give it a moment, then try again."
        : `The assistant hit a problem (HTTP ${res.status}). Try again in a moment.`,
      raw.slice(0, 300),
    );
  }

  const contentType = res.headers.get("content-type")?.toLowerCase() ?? "";
  if (contentType.includes("application/json") || contentType.includes("+json")) {
    const raw = await res.text();
    let payload: unknown = raw;
    try {
      const parsed: unknown = JSON.parse(raw);
      if (typeof parsed === "string" || (parsed && typeof parsed === "object")) {
        payload = parsed;
      }
    } catch {
      // Keep plain strings returned with a JSON content type readable.
    }

    const answer = extractAnswer(payload);
    if (answer) return answer;
    throw new RequestError(
      "The assistant answered in a format I couldn’t read. Try again.",
      `Unexpected response body: ${raw.slice(0, 300)}`,
    );
  }

  const reader = res.body?.getReader();
  if (!reader) {
    throw new RequestError("The assistant returned an empty response.");
  }

  const decoder = new TextDecoder();
  let answer = "";

  if (contentType.includes("text/event-stream")) {
    let buffer = "";
    let eventData: string[] = [];

    const dispatchEvent = () => {
      if (eventData.length === 0) return;
      const chunk = decodeStreamEvent(eventData.join("\n"));
      eventData = [];
      if (!chunk) return;
      answer += chunk;
      onStream(answer);
    };

    const processLine = (line: string) => {
      const normalizedLine = line.endsWith("\r") ? line.slice(0, -1) : line;
      if (normalizedLine === "") {
        dispatchEvent();
      } else if (normalizedLine.startsWith("data:")) {
        eventData.push(normalizedLine.slice(5).replace(/^ /, ""));
      }
    };

    while (true) {
      const { done, value } = await reader.read();
      buffer += decoder.decode(value, { stream: !done });
      const lines = buffer.split("\n");
      buffer = lines.pop() ?? "";
      for (const line of lines) processLine(line);
      if (done) break;
    }
    if (buffer) processLine(buffer);
    dispatchEvent();
  } else {
    while (true) {
      const { done, value } = await reader.read();
      const chunk = decoder.decode(value, { stream: !done });
      if (chunk) {
        answer += chunk;
        onStream(answer);
      }
      if (done) break;
    }
  }

  answer = answer.trim();
  if (!answer) {
    throw new RequestError(
      "The assistant returned an empty response.",
    );
  }
  return answer;
}

// ─────────────────────────────────────────────────────────────
// SMALL HOOKS
// ─────────────────────────────────────────────────────────────

function useMediaQuery(query: string): boolean {
  const subscribe = useCallback(
    (notify: () => void) => {
      const mql = window.matchMedia(query);
      mql.addEventListener("change", notify);
      return () => mql.removeEventListener("change", notify);
    },
    [query],
  );
  return useSyncExternalStore(
    subscribe,
    () => window.matchMedia(query).matches,
    () => false,
  );
}

// ─────────────────────────────────────────────────────────────
// COMPONENT
// ─────────────────────────────────────────────────────────────

export default function Chatbot({
  endpoint = DEFAULT_ENDPOINT,
  greeting = DEFAULT_GREETING,
  suggestions = DEFAULT_SUGGESTIONS,
}: ChatbotProps) {
  const [open, setOpen] = useState(false);
  const [messages, setMessages] = useState<Turn[]>([
    { id: 0, role: "bot", text: greeting },
  ]);
  const [draft, setDraft] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<Failure | null>(null);

  const isSheet = useMediaQuery("(max-width: 640px)");

  const panelRef = useRef<HTMLDivElement>(null);
  const logRef = useRef<HTMLDivElement>(null);
  const inputRef = useRef<HTMLTextAreaElement>(null);
  const launcherRef = useRef<HTMLButtonElement>(null);
  const abortRef = useRef<AbortController | null>(null);
  const inFlight = useRef(false);
  const nextId = useRef(1);
  const wasOpen = useRef(false);

  const panelId = useId();
  const titleId = useId();
  const inputId = useId();
  const hintId = useId();

  // ── send a question ───────────────────────────────────────
  const ask = useCallback(
    async (question: string, isRetry = false) => {
      if (inFlight.current) return; // blocks duplicate submissions
      inFlight.current = true;
      setError(null);
      if (!isRetry) {
        const id = nextId.current++;
        setMessages((prev) => [...prev, { id, role: "user", text: question }]);
      }
      setLoading(true);

      const controller = new AbortController();
      abortRef.current = controller;
      const isCurrent = () => abortRef.current === controller;
      const botId = nextId.current++;
      const updateBotMessage = (text: string) => {
        setMessages((prev) => {
          if (prev.some((message) => message.id === botId)) {
            return prev.map((message) =>
              message.id === botId ? { ...message, text } : message,
            );
          }
          return [...prev, { id: botId, role: "bot", text }];
        });
      };
      let timedOut = false;
      const timer = window.setTimeout(() => {
        timedOut = true;
        controller.abort();
      }, REQUEST_TIMEOUT_MS);

      try {
        const answer = await requestAnswer(
          endpoint,
          question,
          controller.signal,
          (partialAnswer) => {
            if (isCurrent()) updateBotMessage(partialAnswer);
          },
        );
        if (!isCurrent()) return; // conversation was reset mid-flight
        updateBotMessage(answer);
      } catch (err) {
        if (!isCurrent()) return;
        console.error("[Chatbot] request failed:", err);
        if (timedOut) {
          setError({
            question,
            message: "That took longer than expected. Give it another go.",
          });
        } else if (err instanceof RequestError) {
          setError({ question, message: err.message, detail: err.detail });
        } else {
          setError({
            question,
            message: "Something went wrong. Please try again.",
          });
        }
      } finally {
        window.clearTimeout(timer);
        if (isCurrent()) {
          abortRef.current = null;
          inFlight.current = false;
          setLoading(false);
        }
      }
    },
    [endpoint],
  );

  const submit = useCallback(
    (value: string) => {
      const question = value.trim();
      if (!question || inFlight.current) return;
      setDraft("");
      void ask(question);
    },
    [ask],
  );

  function onSubmit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    submit(draft);
  }

  function onInputKeyDown(e: KeyboardEvent<HTMLTextAreaElement>) {
    if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
      e.preventDefault();
      submit(draft);
    }
  }

  function retry() {
    if (!error) return;
    void ask(error.question, true);
    inputRef.current?.focus();
  }

  function reset() {
    abortRef.current?.abort();
    abortRef.current = null;
    inFlight.current = false;
    nextId.current = 1;
    setLoading(false);
    setError(null);
    setDraft("");
    setMessages([{ id: 0, role: "bot", text: greeting }]);
    inputRef.current?.focus();
  }

  // ── keyboard handling on the panel ────────────────────────
  function onPanelKeyDown(e: KeyboardEvent<HTMLDivElement>) {
    if (e.key === "Escape") {
      e.stopPropagation();
      setOpen(false);
      return;
    }
    // Full-screen sheet on phones behaves as a modal, so keep Tab inside it.
    if (e.key !== "Tab" || !isSheet || !panelRef.current) return;
    const focusable = Array.from(
      panelRef.current.querySelectorAll<HTMLElement>(
        'button:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])',
      ),
    );
    if (focusable.length === 0) return;
    const first = focusable[0];
    const last = focusable[focusable.length - 1];
    const active = document.activeElement;
    if (e.shiftKey && (active === first || active === panelRef.current)) {
      e.preventDefault();
      last.focus();
    } else if (!e.shiftKey && active === last) {
      e.preventDefault();
      first.focus();
    }
  }

  // ── effects (no setState inside any of them) ──────────────
  useEffect(() => {
    if (open) {
      // On phones, focusing the field would pop the keyboard before the
      // person has even read the greeting.
      if (isSheet) panelRef.current?.focus({ preventScroll: true });
      else inputRef.current?.focus({ preventScroll: true });
    } else if (wasOpen.current) {
      launcherRef.current?.focus({ preventScroll: true });
    }
    wasOpen.current = open;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [open]);

  useEffect(() => {
    if (!open || !isSheet) return;
    const previous = document.body.style.overflow;
    document.body.style.overflow = "hidden";
    return () => {
      document.body.style.overflow = previous;
    };
  }, [open, isSheet]);

  useEffect(() => {
    const el = logRef.current;
    if (el) el.scrollTop = el.scrollHeight;
  }, [messages, loading, error, open]);

  useEffect(() => {
    const el = inputRef.current;
    if (!el) return;
    el.style.height = "auto";
    el.style.height = `${Math.min(el.scrollHeight, 132)}px`;
  }, [draft, open]);

  useEffect(() => () => abortRef.current?.abort(), []);

  const canSend = draft.trim().length > 0 && !loading;
  const showSuggestions =
    messages.length === 1 && !loading && !error && suggestions.length > 0;
  const showDetail = process.env.NODE_ENV !== "production";

  return (
    <div className="cb-root">
      <style dangerouslySetInnerHTML={{ __html: CSS }} />

      <button
        ref={launcherRef}
        type="button"
        className="cb-launcher"
        data-open={open}
        aria-expanded={open}
        aria-controls={panelId}
        onClick={() => setOpen((v) => !v)}
      >
        <span className="cb-dot" aria-hidden="true" />
        <span>{open ? "Close" : "Ask a question"}</span>
      </button>

      <div
        ref={panelRef}
        id={panelId}
        className="cb-panel"
        role="dialog"
        aria-modal={isSheet}
        aria-labelledby={titleId}
        tabIndex={-1}
        hidden={!open}
        onKeyDown={onPanelKeyDown}
      >
        <header className="cb-head">
          <div>
            <p className="cb-kicker">
              <span className="cb-dot" aria-hidden="true" />
              Automated replies
            </p>
            <h2 id={titleId} className="cb-title">
              Ask about <em>the work</em>
            </h2>
          </div>
          <div className="cb-tools">
            {(messages.length > 1 || error) && (
              <button type="button" className="cb-tool" onClick={reset}>
                New chat
              </button>
            )}
            <button
              type="button"
              className="cb-x"
              aria-label="Close chat"
              onClick={() => setOpen(false)}
            >
              <svg
                width="16"
                height="16"
                viewBox="0 0 20 20"
                fill="none"
                stroke="currentColor"
                strokeWidth="1.5"
                strokeLinecap="round"
                aria-hidden="true"
              >
                <line x1="4" y1="4" x2="16" y2="16" />
                <line x1="16" y1="4" x2="4" y2="16" />
              </svg>
            </button>
          </div>
        </header>

        <div
          ref={logRef}
          className="cb-log"
          role="log"
          aria-label="Conversation"
          tabIndex={0}
        >
          {messages.map((m) =>
            m.role === "user" ? (
              <div key={m.id} className="cb-turn cb-turn--user">
                <span className="cb-who">You</span>
                <p className="cb-user">{m.text}</p>
              </div>
            ) : (
              <div key={m.id} className="cb-turn">
                <span className="cb-who">Reply</span>
                <div className="cb-bot">
                  <ReactMarkdown>{m.text}</ReactMarkdown>
                </div>
              </div>
            ),
          )}

          {showSuggestions && (
            <div className="cb-chips" role="group" aria-label="Suggested questions">
              {suggestions.map((s) => (
                <button
                  key={s}
                  type="button"
                  className="cb-chip"
                  onClick={() => submit(s)}
                >
                  {s}
                </button>
              ))}
            </div>
          )}

          {loading && (
            <div className="cb-turn" role="status">
              <span className="cb-who">Reply</span>
              <p className="cb-bot cb-wait">
                Writing back
                <span className="cb-caret" aria-hidden="true" />
              </p>
            </div>
          )}

          {error && (
            <div className="cb-error" role="alert">
              <p className="cb-error-k">Didn’t go through</p>
              <p className="cb-error-m">{error.message}</p>
              {showDetail && error.detail && (
                <p className="cb-error-d">{error.detail}</p>
              )}
              <button type="button" className="cb-link" onClick={retry}>
                Try again ↻
              </button>
            </div>
          )}
        </div>

        <div className="cb-foot">
          <form className="cb-form" onSubmit={onSubmit} noValidate>
            <label htmlFor={inputId} className="cb-sr">
              Your question
            </label>
            <textarea
              ref={inputRef}
              id={inputId}
              className="cb-input"
              rows={1}
              value={draft}
              maxLength={MAX_LENGTH}
              placeholder="Type your question…"
              autoComplete="off"
              enterKeyHint="send"
              aria-describedby={hintId}
              onChange={(e) => setDraft(e.target.value)}
              onKeyDown={onInputKeyDown}
            />
            <button type="submit" className="cb-send" disabled={!canSend}>
              <span>{loading ? "Waiting" : "Send"}</span>
              <span aria-hidden="true">→</span>
            </button>
          </form>
          <p className="cb-hint">
            <span id={hintId} className="cb-sr">
              Press Enter to send, Shift and Enter for a new line. Replies are
              machine-written.
            </span>
            <span className="cb-keys" aria-hidden="true">
              ↵ send · ⇧↵ new line
            </span>
            <span aria-hidden="true">
              {draft.length > MAX_LENGTH * 0.8
                ? `${draft.length}/${MAX_LENGTH}`
                : "Machine-written"}
            </span>
          </p>
        </div>
      </div>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────
// STYLES — scoped under .cb-*, built on the site's CSS variables
// so light/dark follows the existing `.dark` class on <html>.
// ─────────────────────────────────────────────────────────────

const CSS = `
.cb-root{--cb-danger:#A64A33;--cb-shadow:0 30px 60px -28px rgba(27,25,21,.38),0 1px 0 rgba(27,25,21,.05)}
.dark .cb-root{--cb-danger:#E58E75;--cb-shadow:0 30px 60px -24px rgba(0,0,0,.75)}
.cb-sr{position:absolute;width:1px;height:1px;margin:-1px;padding:0;overflow:hidden;clip:rect(0,0,0,0);white-space:nowrap;border:0}
.cb-root button:focus-visible,.cb-root [tabindex]:focus-visible{outline:2px solid var(--color-accent-deep);outline-offset:3px}
.cb-root textarea:focus-visible{outline:none}

/* launcher */
.cb-launcher{position:fixed;right:calc(20px + env(safe-area-inset-right,0px));bottom:calc(20px + env(safe-area-inset-bottom,0px));z-index:150;display:inline-flex;align-items:center;gap:10px;padding:12px 18px;overflow:hidden;isolation:isolate;cursor:pointer;background:var(--color-text);color:var(--color-bg);border:1px solid var(--color-text);border-radius:2px;box-shadow:var(--cb-shadow);font-family:var(--font-mono);font-size:11px;letter-spacing:.12em;text-transform:uppercase;white-space:nowrap;transition:color .38s ease}
.cb-launcher::before{content:"";position:absolute;inset:0;z-index:-1;background:var(--color-bg);transform:translateX(-105%);transition:transform .38s cubic-bezier(.4,0,0,1)}
@media (hover:hover){.cb-launcher:hover{color:var(--color-text)}.cb-launcher:hover::before{transform:translateX(0)}}
.cb-dot{flex:none;width:6px;height:6px;border-radius:50%;background:var(--color-accent);animation:cb-breathe 2.8s ease-in-out infinite}

/* panel */
.cb-panel{position:fixed;right:calc(20px + env(safe-area-inset-right,0px));bottom:calc(76px + env(safe-area-inset-bottom,0px));z-index:200;display:flex;flex-direction:column;width:min(404px,calc(100vw - 32px));height:min(640px,calc(100vh - 120px));height:min(640px,calc(100dvh - 120px));overflow:hidden;background:var(--color-bg);color:var(--color-text);border:1px solid var(--color-divider);border-radius:3px;box-shadow:var(--cb-shadow);transform-origin:100% 100%;animation:cb-in .32s cubic-bezier(.2,.7,.2,1) both}
.cb-panel[hidden]{display:none}
.cb-panel:focus{outline:none}

/* header */
.cb-head{display:flex;align-items:flex-start;justify-content:space-between;gap:16px;padding:18px 14px 16px 20px;background:var(--color-surface);border-bottom:1px solid var(--color-divider)}
.cb-kicker{display:flex;align-items:center;gap:8px;margin-bottom:10px;font-family:var(--font-mono);font-size:9px;letter-spacing:.16em;text-transform:uppercase;color:var(--color-muted)}
.cb-title{font-family:var(--font-serif);font-size:24px;font-weight:400;line-height:1.1;letter-spacing:-.01em;color:var(--color-text)}
.cb-title em{font-style:italic;color:var(--color-muted)}
.cb-tools{display:flex;align-items:center;gap:4px;margin-top:-4px}
.cb-tool{padding:7px 8px;border-radius:2px;font-family:var(--font-mono);font-size:9px;letter-spacing:.14em;text-transform:uppercase;color:var(--color-muted);transition:color .2s ease,background .2s ease}
.cb-x{display:flex;align-items:center;justify-content:center;width:32px;height:32px;border-radius:4px;color:var(--color-muted);transition:color .2s ease,background .2s ease}
@media (hover:hover){.cb-tool:hover,.cb-x:hover{color:var(--color-text);background:var(--color-accent-tint)}}

/* transcript */
.cb-log{flex:1;min-height:0;display:flex;flex-direction:column;gap:24px;padding:22px 20px 8px;overflow-y:auto;overscroll-behavior:contain;scrollbar-width:thin;scrollbar-color:var(--color-divider) transparent}
.cb-log::after{content:"";flex:none;height:8px}
.cb-turn{display:flex;flex-direction:column;gap:8px;animation:cb-rise .4s ease both}
.cb-turn--user{align-items:flex-end;text-align:right}
.cb-who{font-family:var(--font-mono);font-size:9px;letter-spacing:.16em;text-transform:uppercase;color:var(--color-muted)}
.cb-user{max-width:90%;font-family:var(--font-serif);font-size:19px;font-style:italic;line-height:1.35;color:var(--color-text);white-space:pre-wrap;overflow-wrap:anywhere}
.cb-bot{padding-left:14px;border-left:1px solid var(--color-accent);font-family:var(--font-sans);font-size:14.5px;font-weight:400;line-height:1.75;letter-spacing:.005em;color:var(--color-text);overflow-wrap:anywhere}
.cb-bot > :first-child{margin-top:0}
.cb-bot > :last-child{margin-bottom:0}
.cb-bot p{margin:0 0 .75em;white-space:pre-wrap}
.cb-bot h1,.cb-bot h2,.cb-bot h3,.cb-bot h4,.cb-bot h5,.cb-bot h6{margin:.8em 0 .35em;font-family:var(--font-serif);font-weight:500;line-height:1.25;color:var(--color-text)}
.cb-bot h1{font-size:1.45em}
.cb-bot h2{font-size:1.3em}
.cb-bot h3,.cb-bot h4,.cb-bot h5,.cb-bot h6{font-size:1.12em}
.cb-bot strong{font-weight:700;color:var(--color-text)}
.cb-bot em{font-style:italic}
.cb-bot ul,.cb-bot ol{margin:.4em 0 .8em;padding-left:1.5em}
.cb-bot li+li{margin-top:.25em}
.cb-bot blockquote{margin:.5em 0;padding-left:12px;border-left:2px solid var(--color-divider);color:var(--color-muted)}
.cb-bot code{padding:.1em .3em;background:var(--color-surface);font-family:var(--font-mono);font-size:.9em}
.cb-bot pre{margin:.6em 0;padding:10px;overflow-x:auto;background:var(--color-surface)}
.cb-bot pre code{padding:0;background:none}
.cb-bot a{color:var(--color-accent-deep);text-decoration:underline;text-underline-offset:2px}
.cb-wait{color:var(--color-muted);font-family:var(--font-mono);font-size:11px;letter-spacing:.12em;text-transform:uppercase}
.cb-caret{display:inline-block;width:7px;height:1em;margin-left:6px;vertical-align:-2px;background:var(--color-accent-deep);animation:cb-blink 1s steps(1) infinite}

/* suggestions */
.cb-chips{display:flex;flex-wrap:wrap;gap:8px;margin-top:-8px}
.cb-chip{padding:8px 12px;border:1px solid var(--color-divider);border-radius:2px;font-family:var(--font-sans);font-size:13px;line-height:1.4;text-align:left;color:var(--color-muted);transition:color .2s ease,border-color .2s ease,background .2s ease}
@media (hover:hover){.cb-chip:hover{color:var(--color-text);border-color:var(--color-accent);background:var(--color-accent-tint)}}

/* error */
.cb-error{display:flex;flex-direction:column;align-items:flex-start;gap:6px;padding:12px 14px;border:1px solid var(--color-divider);border-left:2px solid var(--cb-danger);border-radius:2px;animation:cb-rise .3s ease both}
.cb-error-k{font-family:var(--font-mono);font-size:9px;letter-spacing:.16em;text-transform:uppercase;color:var(--cb-danger)}
.cb-error-m{font-size:14px;line-height:1.6;color:var(--color-text)}
.cb-error-d{font-family:var(--font-mono);font-size:10px;line-height:1.6;color:var(--color-muted);overflow-wrap:anywhere}
.cb-link{margin-top:4px;padding:4px 0;border-bottom:1px solid currentColor;font-family:var(--font-mono);font-size:10px;letter-spacing:.14em;text-transform:uppercase;color:var(--color-text);transition:color .2s ease}
@media (hover:hover){.cb-link:hover{color:var(--color-accent-deep)}}

/* composer */
.cb-foot{padding:6px 20px 14px;background:var(--color-bg);border-top:1px solid var(--color-divider)}
.cb-form{display:flex;align-items:flex-end;gap:14px}
.cb-input{display:block;flex:1;min-width:0;min-height:44px;max-height:132px;padding:12px 0 10px;overflow-y:auto;background:transparent;border:0;border-bottom:1px solid var(--color-divider);border-radius:0;font-family:var(--font-sans);font-size:15px;font-weight:400;line-height:1.5;color:var(--color-text);resize:none;-webkit-appearance:none;appearance:none;transition:border-color .25s ease,box-shadow .25s ease}
.cb-input::placeholder{color:var(--color-muted);font-style:italic;opacity:.85}
.cb-input:focus{border-bottom-color:var(--color-accent-deep);box-shadow:0 1px 0 var(--color-accent-deep)}
.cb-send{position:relative;isolation:isolate;display:inline-flex;align-items:center;gap:8px;margin-bottom:6px;padding:10px 14px;overflow:hidden;cursor:pointer;border:1px solid var(--color-text);border-radius:2px;font-family:var(--font-mono);font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:var(--color-text);transition:color .38s ease,opacity .2s ease,border-color .2s ease}
.cb-send::before{content:"";position:absolute;inset:0;z-index:-1;background:var(--color-text);transform:translateX(-105%);transition:transform .38s cubic-bezier(.4,0,0,1)}
@media (hover:hover){.cb-send:not(:disabled):hover{color:var(--color-bg)}.cb-send:not(:disabled):hover::before{transform:translateX(0)}}
.cb-send:disabled{cursor:not-allowed;opacity:.4;border-color:var(--color-muted)}
.cb-hint{display:flex;justify-content:space-between;gap:12px;margin-top:6px;font-family:var(--font-mono);font-size:9px;letter-spacing:.12em;text-transform:uppercase;color:var(--color-muted)}

/* phones: full-height sheet */
@media (max-width:640px){
  .cb-launcher{right:calc(16px + env(safe-area-inset-right,0px));bottom:calc(16px + env(safe-area-inset-bottom,0px))}
  .cb-launcher[data-open="true"]{display:none}
  .cb-panel{inset:0;width:auto;height:auto;border:0;border-radius:0;transform-origin:50% 100%;animation-name:cb-sheet}
  .cb-head{padding-top:calc(18px + env(safe-area-inset-top,0px))}
  .cb-foot{padding-bottom:calc(14px + env(safe-area-inset-bottom,0px))}
  .cb-input{font-size:16px}
  .cb-keys{display:none}
  .cb-hint{justify-content:flex-end}
}
@media (hover:none){.cb-keys{display:none}.cb-hint{justify-content:flex-end}}

@keyframes cb-in{from{opacity:0;transform:translateY(10px) scale(.98)}to{opacity:1;transform:none}}
@keyframes cb-sheet{from{opacity:0;transform:translateY(24px)}to{opacity:1;transform:none}}
@keyframes cb-rise{from{opacity:0;transform:translateY(8px)}to{opacity:1;transform:none}}
@keyframes cb-breathe{0%,100%{opacity:.45;transform:scale(.85)}50%{opacity:1;transform:scale(1)}}
@keyframes cb-blink{0%,49%{opacity:1}50%,100%{opacity:0}}

@media (prefers-reduced-motion:reduce){
  .cb-root *,.cb-root *::before,.cb-root *::after{animation-duration:.001ms!important;animation-iteration-count:1!important;transition-duration:.001ms!important}
}
@media print{.cb-root{display:none}}
`;
