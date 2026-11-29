import { NextResponse } from "next/server";

export async function POST(request: Request) {
  const { password } = await request.json();

  // Get the beta password from environment variable
  const betaPassword = process.env.BETA_ACCESS_PASSWORD;

  // If no password is configured, beta protection is disabled
  if (!betaPassword) {
    return NextResponse.json({ error: "Beta access not configured" }, { status: 500 });
  }

  if (password === betaPassword) {
    const response = NextResponse.json({ success: true });

    // Set a cookie that expires in 30 days
    response.cookies.set("beta_access", "granted", {
      httpOnly: true,
      secure: process.env.NODE_ENV === "production",
      sameSite: "lax",
      maxAge: 60 * 60 * 24 * 30, // 30 days
      path: "/",
    });

    return response;
  }

  return NextResponse.json({ error: "Invalid password" }, { status: 401 });
}
