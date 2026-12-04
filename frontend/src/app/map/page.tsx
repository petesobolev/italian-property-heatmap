"use client";

import dynamic from "next/dynamic";
import Link from "next/link";

const MapInner = dynamic(() => import("./MapInner").then((m) => m.MapInner), {
  ssr: false,
  loading: () => (
    <div className="map-loading">
      <div className="map-loading__spinner" />
      <span className="map-loading__text">Loading map...</span>
      <style jsx>{`
        .map-loading {
          width: 100%;
          height: 100%;
          display: flex;
          flex-direction: column;
          align-items: center;
          justify-content: center;
          background: #0d0f12;
          gap: 16px;
        }
        .map-loading__spinner {
          width: 40px;
          height: 40px;
          border: 3px solid rgba(196, 120, 92, 0.2);
          border-top-color: #c4785c;
          border-radius: 50%;
          animation: spin 1s linear infinite;
        }
        @keyframes spin {
          to { transform: rotate(360deg); }
        }
        .map-loading__text {
          font-size: 0.8rem;
          color: #6b7a90;
          letter-spacing: 0.05em;
        }
      `}</style>
    </div>
  ),
});

export default function MapPage() {
  return (
    <div className="map-page">
      {/* Top Navigation Bar */}
      <nav className="map-nav">
        <Link
          href="/"
          className="map-nav__logo"
          style={{ display: 'flex', flexDirection: 'row', alignItems: 'center', gap: '12px', textDecoration: 'none' }}
        >
          <img
            src="/supersavvytravelers.png"
            alt="Super Savvy Travelers"
            style={{ height: '36px', width: 'auto', objectFit: 'contain', flexShrink: 0 }}
          />
          <span className="map-nav__logo-text">Super Savvy Travelers</span>
        </Link>
        <div className="map-nav__links">
          <Link href="/map" className="map-nav__link map-nav__link--active">
            Map
          </Link>
          <Link href="/rankings" className="map-nav__link">
            Rankings
          </Link>
          <Link href="/methodology" className="map-nav__link">
            Methodology
          </Link>
        </div>
      </nav>

      {/* Map Container */}
      <main className="map-main">
        <MapInner />
      </main>

      <style jsx>{`
        .map-page {
          /* Use dvh for mobile browsers, with vh fallback */
          height: 100vh;
          height: 100dvh;
          display: flex;
          flex-direction: column;
          background: #0d0f12;
          overflow: hidden;
          /* Prevent iOS bounce/overscroll */
          position: fixed;
          inset: 0;
          touch-action: none;
        }

        .map-nav {
          height: 56px;
          min-height: 56px;
          flex-shrink: 0;
          display: flex;
          align-items: center;
          justify-content: space-between;
          padding: 0 24px;
          /* Add safe area padding for mobile notches */
          padding-top: env(safe-area-inset-top, 0);
          background: linear-gradient(180deg,
            rgba(22, 25, 32, 0.98) 0%,
            rgba(13, 15, 18, 0.95) 100%
          );
          border-bottom: 1px solid rgba(255, 255, 255, 0.06);
          z-index: 100;
        }

        .map-nav__logo {
          display: flex;
          flex-direction: row;
          align-items: center;
          gap: 12px;
          text-decoration: none;
          white-space: nowrap;
        }

        .map-nav__logo-img {
          height: 36px;
          width: auto;
          object-fit: contain;
          flex-shrink: 0;
        }

        .map-nav__logo-text {
          font-size: 1.1rem;
          font-weight: 600;
          color: #f0f2f5;
        }

        .map-nav__links {
          display: flex;
          align-items: center;
          gap: 8px;
        }

        .map-nav__link {
          padding: 8px 16px;
          font-size: 0.8rem;
          font-weight: 500;
          color: #8b9bb4;
          text-decoration: none;
          border-radius: 8px;
          transition: all 0.2s ease;
        }

        .map-nav__link:hover {
          color: #d0d7e2;
          background: rgba(255, 255, 255, 0.04);
        }

        .map-nav__link--active {
          color: #f0f2f5;
          background: rgba(196, 120, 92, 0.15);
        }

        .map-main {
          flex: 1;
          position: relative;
          min-height: 0;
          /* Re-enable touch for map panning */
          touch-action: pan-x pan-y pinch-zoom;
        }

        /* Mobile portrait adjustments */
        @media (max-width: 768px) and (orientation: portrait) {
          .map-nav {
            height: calc(48px + env(safe-area-inset-top, 0));
            min-height: calc(48px + env(safe-area-inset-top, 0));
            padding: 0 16px;
            padding-top: env(safe-area-inset-top, 0);
          }

          .map-nav__logo-text {
            font-size: 0.95rem;
          }

          .map-nav__link {
            padding: 6px 10px;
            font-size: 0.75rem;
          }
        }

        /* Very small screens - hide logo text */
        @media (max-width: 400px) {
          .map-nav__logo-text {
            display: none;
          }
        }
      `}</style>
    </div>
  );
}
