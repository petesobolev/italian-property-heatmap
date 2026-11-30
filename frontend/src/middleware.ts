import { NextResponse } from "next/server";
import type { NextRequest } from "next/server";

export function middleware(request: NextRequest) {
  // Check if beta protection is enabled via environment variable
  const betaPassword = process.env.BETA_ACCESS_PASSWORD;

  // If no password is set, beta protection is disabled - allow all access
  if (!betaPassword) {
    return NextResponse.next();
  }

  const { pathname } = request.nextUrl;

  // Allow access to the beta-access page and API routes
  if (
    pathname === "/beta-access" ||
    pathname.startsWith("/api/") ||
    pathname.startsWith("/_next/") ||
    pathname.startsWith("/favicon") ||
    pathname.endsWith(".ico") ||
    pathname.endsWith(".png") ||
    pathname.endsWith(".jpg") ||
    pathname.endsWith(".svg")
  ) {
    return NextResponse.next();
  }

  // Check for beta access cookie
  const betaAccess = request.cookies.get("beta_access");

  if (betaAccess?.value === "granted") {
    // Redirect root to map page
    if (pathname === "/") {
      const url = request.nextUrl.clone();
      url.pathname = "/map";
      return NextResponse.redirect(url);
    }
    return NextResponse.next();
  }

  // Redirect to beta access page
  const url = request.nextUrl.clone();
  url.pathname = "/beta-access";
  return NextResponse.redirect(url);
}

export const config = {
  matcher: [
    /*
     * Match all request paths except:
     * - _next/static (static files)
     * - _next/image (image optimization files)
     * - favicon.ico (favicon file)
     */
    "/((?!_next/static|_next/image|favicon.ico).*)",
  ],
};
