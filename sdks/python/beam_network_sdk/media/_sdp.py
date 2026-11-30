"""SDP helpers for the aiortc connections (no aiortc import: testable without it)."""

from __future__ import annotations

_CANDIDATE = "a=candidate:"
_END_OF_CANDIDATES = "a=end-of-candidates"


def spread_bundle_candidates(sdp: str) -> str:
    """Copy the ICE candidates of a BUNDLE group's first media section into its other sections.

    Nodes list their candidates (and ``a=end-of-candidates``) in the first bundled media section
    only, which RFC 8843 allows: the bundle shares one transport. aiortc reads the candidates of a
    shared transport from the *last* media section of the primary section's kind, so with two or
    more receive slots of a kind it would get none and ICE would never start. Sections that carry
    candidates of their own and sections outside the group are left unchanged; an SDP without a
    BUNDLE group is returned as is."""
    newline = "\r\n" if "\r\n" in sdp else "\n"
    lines = sdp.split(newline)
    trailing = lines and lines[-1] == ""
    if trailing:
        lines = lines[:-1]
    session: list[str] = []
    sections: list[list[str]] = []
    for line in lines:
        if line.startswith("m="):
            sections.append([line])
        elif sections:
            sections[-1].append(line)
        else:
            session.append(line)
    bundle: list[str] = []
    for line in session:
        if line.startswith("a=group:BUNDLE"):
            bundle = line.split()[1:]
            break
    if len(bundle) < 2 or len(sections) < 2:
        return sdp

    def mid(section: list[str]) -> str | None:
        for line in section:
            if line.startswith("a=mid:"):
                return line[len("a=mid:") :].strip()
        return None

    bundled = [section for section in sections if mid(section) in bundle]
    source = next(
        (section for section in bundled if any(line.startswith(_CANDIDATE) for line in section)),
        None,
    )
    if source is None:
        return sdp
    shared = [line for line in source if line.startswith(_CANDIDATE) or line == _END_OF_CANDIDATES]
    changed = False
    for section in bundled:
        if section is source or any(line.startswith(_CANDIDATE) for line in section):
            continue
        section[:] = [line for line in section if line != _END_OF_CANDIDATES] + shared
        changed = True
    if not changed:
        return sdp
    out = session + [line for section in sections for line in section]
    return newline.join(out) + (newline if trailing else "")
