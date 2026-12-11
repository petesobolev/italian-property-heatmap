import type { NextConfig } from "next";

const nextConfig: NextConfig = {
  // Enable gzip/brotli compression for all responses
  compress: true,

  // Remove X-Powered-By header (minor security/size improvement)
  poweredByHeader: false,

  // Optimize production builds
  reactStrictMode: true,
};

export default nextConfig;
