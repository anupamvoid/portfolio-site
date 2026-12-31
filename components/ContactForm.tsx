// components/ContactForm.tsx
"use client";

import { useState, type FormEvent } from "react";
import { submitContactForm, type FormState } from "@/app/actions";

const initialState: FormState = { success: false };

export default function ContactForm() {
  const [state, setState] = useState(initialState);
  const [pending, setPending] = useState(false);

  async function handleSubmit(e: FormEvent<HTMLFormElement>) {
    e.preventDefault();
    if (pending) return;

    const formData = new FormData(e.currentTarget);
    setState(initialState);
    setPending(true);
    try {
      setState(await submitContactForm(initialState, formData));
    } catch (error) {
      console.error("[ContactForm] submission failed:", error);
      setState({
        success: false,
        error: "We couldn’t send your message. Please try again.",
      });
    } finally {
      setPending(false);
    }
  }

  if (state.success) {
    return (
      <div style={{ paddingTop: "40px" }}>
        <p
          style={{
            fontFamily: "var(--font-serif)",
            fontStyle: "italic",
            fontSize: "22px",
            fontWeight: 400,
            lineHeight: 1.5,
            color: "var(--color-text)",
          }}
          className="dark-text"
        >
          Thank you. You&apos;ll hear from{" "}
          <span style={{ color: "var(--color-accent)" }}>[Anupam]</span>{" "}
          within 24 hours.
        </p>
      </div>
    );
  }

  return (
    <form onSubmit={handleSubmit} noValidate>
      <div style={{ display: "flex", flexDirection: "column", gap: "32px" }}>
        <div>
          <input
            type="text"
            name="name"
            id="name"
            placeholder="Name"
            required
            autoComplete="name"
            className="form-input"
          />
        </div>
        <div>
          <input
            type="email"
            name="email"
            id="email"
            placeholder="Email"
            required
            autoComplete="email"
            className="form-input"
          />
        </div>
        <div>
          <textarea
            name="message"
            id="message"
            rows={4}
            placeholder="What custom app, feature, or database tool do you want to build?"
            required
            className="form-input"
          />
        </div>
        <div style={{ display: "flex", flexDirection: "column", gap: "12px" }}>
          <button
            type="submit"
            disabled={pending}
            className="btn-primary"
            style={{
              opacity: pending ? 0.5 : 1,
              cursor: pending ? "wait" : "pointer",
            }}
          >
            {pending ? "Sending..." : "Send Message →"}
          </button>
          {state.error && (
            <p
              style={{
                fontFamily: "var(--font-mono)",
                fontSize: "11px",
                letterSpacing: "0.1em",
                textTransform: "uppercase",
                color: "#C0392B",
                marginTop: "8px",
              }}
            >
              {state.error}
            </p>
          )}
        </div>
      </div>
    </form>
  );
}