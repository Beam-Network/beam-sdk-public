/**
 * The few SDP manipulations WHIP/WHEP need: trickle-ICE fragments (RFC 8840,
 * RFC 9725 section 4.3) and applying an ICE-restart answer fragment to the
 * remote description.
 */

export interface IceCredentials {
  ufrag: string;
  pwd: string;
}

export interface MediaSectionLine {
  mid: string;
  mline: string;
}

function lines(sdp: string): string[] {
  return sdp.split(/\r?\n/).filter((line) => line.length > 0);
}

/** The ICE ufrag and pwd of a description (session level, else the first media section). */
export function iceCredentials(sdp: string): IceCredentials | null {
  let ufrag: string | undefined;
  let pwd: string | undefined;
  for (const line of lines(sdp)) {
    if (ufrag === undefined && line.startsWith("a=ice-ufrag:")) ufrag = line.slice("a=ice-ufrag:".length).trim();
    if (pwd === undefined && line.startsWith("a=ice-pwd:")) pwd = line.slice("a=ice-pwd:".length).trim();
  }
  return ufrag && pwd ? { ufrag, pwd } : null;
}

/** `m=` line and `a=mid:` of every media section, in order. */
export function mediaSections(sdp: string): MediaSectionLine[] {
  const sections: MediaSectionLine[] = [];
  let current: { mline: string; mid?: string } | undefined;
  for (const line of lines(sdp)) {
    if (line.startsWith("m=")) {
      if (current?.mid !== undefined) sections.push({ mid: current.mid, mline: current.mline });
      current = { mline: line };
    } else if (current && line.startsWith("a=mid:")) {
      current.mid = line.slice("a=mid:".length).trim();
    }
  }
  if (current?.mid !== undefined) sections.push({ mid: current.mid, mline: current.mline });
  return sections;
}

/**
 * A trickle-ICE SDP fragment: the ICE credentials, then for each media section
 * that has candidates its `m=` line, `a=mid:` and `a=candidate:` lines. With
 * BUNDLE every candidate belongs to the first section, which is what browsers
 * report; candidates with another `sdpMid` go under that section.
 */
export function trickleFragment(
  localSdp: string,
  candidates: readonly { candidate: string; sdpMid: string | null }[],
  endOfCandidates: boolean,
): string {
  const credentials = iceCredentials(localSdp);
  const sections = mediaSections(localSdp);
  const out: string[] = [];
  if (credentials) out.push(`a=ice-ufrag:${credentials.ufrag}`, `a=ice-pwd:${credentials.pwd}`);
  const byMid = new Map<string, string[]>();
  for (const { candidate, sdpMid } of candidates) {
    const mid = sdpMid ?? sections[0]?.mid ?? "0";
    const list = byMid.get(mid) ?? [];
    list.push(candidate.startsWith("candidate:") ? `a=${candidate}` : candidate);
    byMid.set(mid, list);
  }
  const targets = byMid.size > 0 ? [...byMid.keys()] : endOfCandidates && sections[0] ? [sections[0].mid] : [];
  for (const mid of targets) {
    const section = sections.find((item) => item.mid === mid) ?? sections[0];
    if (!section) continue;
    out.push(section.mline, `a=mid:${mid}`, ...(byMid.get(mid) ?? []));
    if (endOfCandidates) out.push("a=end-of-candidates");
  }
  return `${out.join("\r\n")}\r\n`;
}

/** Remote candidates and ICE credentials of a fragment the server answered with. */
export function parseFragment(fragment: string): {
  credentials: IceCredentials | null;
  candidates: { candidate: string; sdpMid: string | null }[];
} {
  const candidates: { candidate: string; sdpMid: string | null }[] = [];
  let mid: string | null = null;
  for (const line of lines(fragment)) {
    if (line.startsWith("m=")) mid = null;
    else if (line.startsWith("a=mid:")) mid = line.slice("a=mid:".length).trim();
    else if (line.startsWith("a=candidate:")) candidates.push({ candidate: line.slice(2), sdpMid: mid });
  }
  return { credentials: iceCredentials(fragment), candidates };
}

/**
 * The remote description after an ICE restart: the previous answer with the
 * server's new ufrag and pwd, and without its old candidates.
 */
export function withIceCredentials(sdp: string, credentials: IceCredentials): string {
  const out: string[] = [];
  for (const line of lines(sdp)) {
    if (line.startsWith("a=ice-ufrag:")) out.push(`a=ice-ufrag:${credentials.ufrag}`);
    else if (line.startsWith("a=ice-pwd:")) out.push(`a=ice-pwd:${credentials.pwd}`);
    else if (line.startsWith("a=candidate:") || line === "a=end-of-candidates") continue;
    else out.push(line);
  }
  return `${out.join("\r\n")}\r\n`;
}

/**
 * Changes the Opus parameters (`a=fmtp:` of the Opus payload type) of the audio sections `select`
 * picks by position among all media sections: a string replaces the whole line's parameters, a
 * record adds or replaces parameters, `drop` removes them. A section without an Opus fmtp line gets
 * one after its Opus `a=rtpmap:`.
 */
export function withOpusFmtp(
  sdp: string,
  select: (index: number) => boolean,
  set: Record<string, string> | string,
  drop: readonly string[] = [],
): string {
  const input = lines(sdp);
  const out: string[] = [];
  let index = -1;
  let section: string[] = [];
  const flush = (): void => {
    out.push(...(index >= 0 && select(index) ? rewriteOpus(section, set, drop) : section));
    section = [];
  };
  for (const line of input) {
    if (line.startsWith("m=")) {
      flush();
      index += 1;
    }
    section.push(line);
  }
  flush();
  return `${out.join("\r\n")}\r\n`;
}

function rewriteOpus(section: string[], set: Record<string, string> | string, drop: readonly string[]): string[] {
  if (!section[0]?.startsWith("m=audio")) return section;
  const rtpmap = section.find((line) => /^a=rtpmap:\d+ opus\//i.test(line));
  if (!rtpmap) return section;
  const pt = rtpmap.slice("a=rtpmap:".length).split(" ")[0];
  const prefix = `a=fmtp:${pt} `;
  const format = (current: string): string => {
    if (typeof set === "string") return `${prefix}${set}`;
    const parameters = new Map<string, string>();
    for (const item of current.split(";")) {
      const [key, ...value] = item.split("=");
      const name = key?.trim();
      if (name) parameters.set(name, value.join("=").trim());
    }
    for (const name of drop) parameters.delete(name);
    for (const [name, value] of Object.entries(set)) parameters.set(name, value);
    return `${prefix}${[...parameters].map(([name, value]) => `${name}=${value}`).join(";")}`;
  };
  if (section.some((line) => line.startsWith(prefix)))
    return section.map((line) => (line.startsWith(prefix) ? format(line.slice(prefix.length)) : line));
  const at = section.indexOf(rtpmap) + 1;
  return [...section.slice(0, at), format(""), ...section.slice(at)];
}
