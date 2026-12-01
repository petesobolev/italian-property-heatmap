"use client";

import { useState } from "react";
import { useRouter } from "next/navigation";
import "./beta-access.css";

export default function BetaAccessPage() {
  const [password, setPassword] = useState("");
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const router = useRouter();

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    setLoading(true);
    setError("");

    try {
      const res = await fetch("/api/beta-access", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ password }),
      });

      if (res.ok) {
        router.push("/map");
        router.refresh();
      } else {
        setError("Invalid access code");
      }
    } catch {
      setError("Something went wrong. Please try again.");
    } finally {
      setLoading(false);
    }
  };

  return (
    <div className="beta-access">
      <div className="beta-access__card">
        <img
          src="/sst-logo.png"
          alt="Super Savvy Travelers"
          className="beta-access__logo"
        />
        <h1 className="beta-access__title">Italian Property Valuator</h1>
        <p className="beta-access__subtitle">Private Beta</p>

        <form onSubmit={handleSubmit} className="beta-access__form">
          <label htmlFor="password" className="beta-access__label">
            Enter your access code
          </label>
          <input
            id="password"
            type="password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
            className="beta-access__input"
            placeholder="Access code"
            autoFocus
            disabled={loading}
          />
          {error && <p className="beta-access__error">{error}</p>}
          <button
            type="submit"
            className="beta-access__button"
            disabled={loading || !password}
          >
            {loading ? "Checking..." : "Enter Beta"}
          </button>
        </form>

        <p className="beta-access__footer">
          Don&apos;t have an access code? Contact the developer.
        </p>
      </div>
    </div>
  );
}
