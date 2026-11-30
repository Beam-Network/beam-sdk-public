/**
 * Helpers shared by the example pages: the signed-in user (a stand-in), the
 * backend's config, and token sources for the SDK.
 */

export const el = (id) => document.getElementById(id);

/** The demo "login": a name kept in localStorage and sent as x-demo-user. */
export function currentUser() {
  let user = localStorage.getItem("beam-demo-user");
  if (!user) {
    user = `user-${Math.random().toString(36).slice(2, 8)}`;
    localStorage.setItem("beam-demo-user", user);
  }
  return user;
}

export async function loadConfig() {
  const response = await fetch("/api/config");
  return response.json();
}

/**
 * A token source for the SDK: a function, so the SDK can ask for a fresh token
 * when it re-joins after the current one expired.
 */
export function tokenSource(session, role) {
  return async () => {
    const response = await fetch("/api/token", {
      method: "POST",
      headers: { "content-type": "application/json", "x-demo-user": currentUser() },
      body: JSON.stringify({ session, role, name: currentUser() }),
    });
    if (!response.ok) throw new Error(`token request failed: ${response.status}`);
    return (await response.json()).token;
  };
}

export async function createSession(profile, extra = {}) {
  const response = await fetch("/api/sessions", {
    method: "POST",
    headers: { "content-type": "application/json", "x-demo-user": currentUser() },
    body: JSON.stringify({ delivery_profile: profile, ...extra }),
  });
  const body = await response.json();
  if (!response.ok) throw new Error(body.error ?? body.detail ?? `HTTP ${response.status}`);
  return body.id;
}

export function log(listId, message) {
  const item = document.createElement("li");
  item.textContent = `${new Date().toLocaleTimeString()}  ${message}`;
  const list = el(listId);
  list.prepend(item);
  while (list.children.length > 60) list.lastChild.remove();
}

/** Session id from ?session=… so a link can be shared between tabs. */
export function sessionFromUrl() {
  return new URL(location.href).searchParams.get("session") ?? "";
}

export function rememberSession(id) {
  const url = new URL(location.href);
  url.searchParams.set("session", id);
  history.replaceState(null, "", url);
}
