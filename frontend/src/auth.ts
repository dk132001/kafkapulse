import type { AuthConfig } from "./types";

const TOKEN_KEY = "kafkapulse_oidc_tokens";
const PKCE_KEY = "kafkapulse_oidc_pkce";

interface StoredTokens {
  accessToken: string;
  refreshToken?: string;
  idToken?: string;
  expiresAt: number;
}

function base64UrlEncode(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]);
  }
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
}

function randomVerifier(len = 48): string {
  const bytes = new Uint8Array(len);
  crypto.getRandomValues(bytes);
  return base64UrlEncode(bytes);
}

async function sha256Challenge(verifier: string): Promise<string> {
  const data = new TextEncoder().encode(verifier);
  const digest = await crypto.subtle.digest("SHA-256", data);
  return base64UrlEncode(new Uint8Array(digest));
}

function redirectUri(): string {
  return window.location.origin + window.location.pathname;
}

export function readStoredTokens(): StoredTokens | null {
  try {
    const raw = sessionStorage.getItem(TOKEN_KEY);
    if (!raw) return null;
    return JSON.parse(raw) as StoredTokens;
  } catch {
    return null;
  }
}

function saveTokens(tok: StoredTokens) {
  sessionStorage.setItem(TOKEN_KEY, JSON.stringify(tok));
}

export function clearTokens() {
  sessionStorage.removeItem(TOKEN_KEY);
  sessionStorage.removeItem(PKCE_KEY);
}

export async function startKeycloakLogin(cfg: AuthConfig): Promise<void> {
  const state = randomVerifier(24);
  const verifier = randomVerifier(48);
  const challenge = await sha256Challenge(verifier);

  sessionStorage.setItem(PKCE_KEY, JSON.stringify({ state, verifier }));

  const params = new URLSearchParams({
    client_id: cfg.clientId,
    redirect_uri: redirectUri(),
    response_type: "code",
    scope: "openid profile email",
    state,
    code_challenge: challenge,
    code_challenge_method: "S256",
  });

  window.location.assign(
    `${cfg.issuerUrl.replace(/\/$/, "")}/protocol/openid-connect/auth?${params.toString()}`
  );
}

export async function handleOidcCallback(cfg: AuthConfig): Promise<boolean> {
  const url = new URL(window.location.href);
  const code = url.searchParams.get("code");
  const state = url.searchParams.get("state");
  if (!code || !state) return false;

  const rawPkce = sessionStorage.getItem(PKCE_KEY);
  sessionStorage.removeItem(PKCE_KEY);
  if (!rawPkce) {
    throw new Error("Missing PKCE session state");
  }
  const pkce = JSON.parse(rawPkce) as { state: string; verifier: string };
  if (pkce.state !== state) {
    throw new Error("OIDC state mismatch");
  }

  const body = new URLSearchParams({
    grant_type: "authorization_code",
    client_id: cfg.clientId,
    code,
    redirect_uri: redirectUri(),
    code_verifier: pkce.verifier,
  });

  const res = await fetch(
    `${cfg.issuerUrl.replace(/\/$/, "")}/protocol/openid-connect/token`,
    {
      method: "POST",
      headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body,
    }
  );
  if (!res.ok) {
    const txt = await res.text();
    throw new Error(`OIDC token exchange failed: ${txt || res.status}`);
  }
  const data = (await res.json()) as {
    access_token: string;
    refresh_token?: string;
    id_token?: string;
    expires_in?: number;
  };
  saveTokens({
    accessToken: data.access_token,
    refreshToken: data.refresh_token,
    idToken: data.id_token,
    expiresAt: Date.now() + ((data.expires_in ?? 300) - 30) * 1000,
  });

  url.searchParams.delete("code");
  url.searchParams.delete("state");
  url.searchParams.delete("session_state");
  url.searchParams.delete("iss");
  window.history.replaceState({}, document.title, url.pathname + url.search);
  return true;
}

export async function getValidAccessToken(cfg?: AuthConfig): Promise<string | null> {
  const stored = readStoredTokens();
  if (!stored) return null;
  if (Date.now() < stored.expiresAt) {
    return stored.accessToken;
  }
  if (!stored.refreshToken || !cfg?.issuerUrl) {
    clearTokens();
    return null;
  }

  try {
    const body = new URLSearchParams({
      grant_type: "refresh_token",
      client_id: cfg.clientId,
      refresh_token: stored.refreshToken,
    });
    const res = await fetch(
      `${cfg.issuerUrl.replace(/\/$/, "")}/protocol/openid-connect/token`,
      {
        method: "POST",
        headers: { "Content-Type": "application/x-www-form-urlencoded" },
        body,
      }
    );
    if (!res.ok) {
      clearTokens();
      return null;
    }
    const data = (await res.json()) as {
      access_token: string;
      refresh_token?: string;
      id_token?: string;
      expires_in?: number;
    };
    saveTokens({
      accessToken: data.access_token,
      refreshToken: data.refresh_token ?? stored.refreshToken,
      idToken: data.id_token ?? stored.idToken,
      expiresAt: Date.now() + ((data.expires_in ?? 300) - 30) * 1000,
    });
    return data.access_token;
  } catch {
    clearTokens();
    return null;
  }
}

export function logoutKeycloak(cfg?: AuthConfig): void {
  const stored = readStoredTokens();
  clearTokens();
  if (cfg?.authEnabled && cfg.issuerUrl) {
    const params = new URLSearchParams({
      post_logout_redirect_uri: redirectUri(),
      client_id: cfg.clientId,
    });
    if (stored?.idToken) {
      params.set("id_token_hint", stored.idToken);
    }
    window.location.assign(
      `${cfg.issuerUrl.replace(/\/$/, "")}/protocol/openid-connect/logout?${params.toString()}`
    );
  }
}
